//! Object-plane fetch grants: the orchestrator-signed token an enrolled mirror
//! verifies offline, and the requester's proof of possession that binds it.
//!
//! A grant is `b64url(claims).b64url(sig)`, where `sig` is the orchestrator's
//! Ed25519 signature over [`GRANT_DOMAIN`] followed by the exact claims bytes.
//! It rides in `Authorization: CairnObjectGrant <token>`. The requester proves
//! it holds the key named by the grant's `cnf.jkt` (an RFC 7638 thumbprint)
//! with a fresh `Cairn-Object-Proof` header per request, signed under
//! [`PROOF_DOMAIN`] and covering the method, path and body hash. The mirror
//! verifies and serves only; it never mints, widens, refreshes or forwards a
//! grant.
//!
//! The data types compile everywhere because the executor wire carries them.
//! Minting, proving and verifying link aws-lc-rs through [`crate::pq::sig`],
//! so they sit behind `pq-sig` (and `cfg(test)`, like `pq::sig` itself).
//!
//! No claim names a filesystem path: a grant is about a repository identity
//! and a commit, never about where either lives on a host.

#[cfg(any(test, feature = "pq-sig"))]
use crate::executor_protocol::ObjectTransferCoordinate;
use crate::executor_protocol::RepositoryIdentity;
use crate::identity::PrincipalRef;
use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{HashMap, HashSet};
use std::sync::Mutex;

/// The `Authorization` scheme a grant is presented under.
pub const AUTHORIZATION_SCHEME: &str = "CairnObjectGrant";
/// The header carrying the requester's proof of possession.
pub const PROOF_HEADER: &str = "Cairn-Object-Proof";
/// Domain tag prefixed to the claims bytes the orchestrator signs.
pub const GRANT_DOMAIN: &[u8] = b"cairn.object-grant.v1\0";
/// Domain tag prefixed to the proof bytes the requester signs.
pub const PROOF_DOMAIN: &[u8] = b"cairn.object-proof.v1\0";
pub const GRANT_VERSION: u32 = 1;
pub const GRANT_PURPOSE: &str = "object-grant";
/// The `alg` of an Ed25519-signed grant, and of a verifying key for one.
pub const ALG_ED25519: &str = "ed25519";
/// How long a grant lives. An expired grant means fallback, never failure.
pub const GRANT_TTL_SECS: i64 = 600;
/// Clock skew tolerated past a grant's `expires_at`.
pub const EXPIRY_SKEW_SECS: i64 = 30;
/// How far a proof's `iat` may sit from the verifier's clock, either way.
pub const PROOF_IAT_WINDOW_SECS: i64 = 60;
/// Seen-proof entries a mirror keeps before it refuses rather than evicts.
pub const REPLAY_CACHE_CAPACITY: usize = 65_536;
/// Proofs a mirror admits for one grant: a fetch and its retries. Without it
/// one grantee minting fresh `jti`s could fill the whole cache.
pub const MAX_PROOFS_PER_GRANT: usize = 8;
/// The mirror's fetch route, as the proof's `htm` and `htu_path` name it.
pub const FETCH_METHOD: &str = "POST";
pub const FETCH_PATH: &str = "/objects/v1/fetch";

/// The header on an executor's orchestrator fetch that a mirror failed first:
/// `<grant_id>;<code>`, the code a [`MirrorFallbackReason`]. The orchestrator
/// journals it as a `fallback` naming the grant; a malformed value is ignored,
/// never a reason to refuse the fetch.
pub const MIRROR_FALLBACK_HEADER: &str = "x-cairn-mirror-fallback";

/// Bounds on untrusted header input, checked before any decoding.
const MAX_TOKEN_BYTES: usize = 8 * 1024;
const MAX_FALLBACK_HEADER_BYTES: usize = 192;
const MAX_GRANT_ID_BYTES: usize = 128;
#[cfg(any(test, feature = "pq-sig"))]
const MAX_JTI_BYTES: usize = 64;

/// What a grant authorizes. Only `FetchCommit` is implemented; the others are
/// reserved so their names are fixed, and the verifier refuses them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ObjectGrantScope {
    FetchCommit {
        repository: RepositoryIdentity,
        want_commit: String,
    },
    UploadDelta {
        repository: RepositoryIdentity,
    },
    ReadBlob {
        sha256: String,
    },
}

/// The proof-of-possession confirmation: the RFC 7638 thumbprint of the
/// requester's registered proof key.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectGrantConfirmation {
    pub jkt: String,
}

/// The signed body of a grant, serialized in this field order with no
/// whitespace. The signature covers the exact bytes received, so a verifier
/// never re-serializes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectGrantClaims {
    pub v: u32,
    pub grant_id: String,
    pub kid: String,
    pub alg: String,
    pub purpose: String,
    pub issuer: PrincipalRef,
    pub audience: PrincipalRef,
    pub principal: PrincipalRef,
    pub cnf: ObjectGrantConfirmation,
    pub scope: ObjectGrantScope,
    pub request_id: String,
    pub attempt_id: String,
    pub issued_at: i64,
    pub expires_at: i64,
}

/// The claims an issuer decides; the signer fills in `v`, `kid`, `alg` and
/// `purpose`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnsignedObjectGrant {
    pub grant_id: String,
    pub issuer: PrincipalRef,
    pub audience: PrincipalRef,
    pub principal: PrincipalRef,
    pub jkt: String,
    pub scope: ObjectGrantScope,
    pub request_id: String,
    pub attempt_id: String,
    pub issued_at: i64,
    pub expires_at: i64,
}

/// A signed grant. It is bearer material until the mirror checks its proof,
/// so it has no `Display`, its `Debug` prints nothing of it, and
/// [`Self::expose`] is the only way to the text. It serializes as a plain
/// string because the executor wire carries it.
#[derive(Clone, PartialEq, Eq)]
pub struct ObjectGrantToken(String);

impl ObjectGrantToken {
    /// The token text, for the `Authorization` header and nowhere else.
    pub fn expose(&self) -> &str {
        &self.0
    }

    /// The token presented in an `Authorization: CairnObjectGrant <token>`
    /// header value, or `None` when the value names another scheme.
    pub fn from_authorization(value: &str) -> Option<Self> {
        let (scheme, token) = value.trim().split_once(' ')?;
        let token = token.trim();
        (scheme == AUTHORIZATION_SCHEME && !token.is_empty()).then(|| Self(token.to_owned()))
    }

    /// The claims as written, **unverified**: for the requester to name the
    /// grant in a fallback header and nothing that authorizes.
    pub fn unverified_claims(&self) -> Option<ObjectGrantClaims> {
        let (claims, _) = split_signed(&self.0)?;
        serde_json::from_slice(&claims).ok()
    }
}

impl std::fmt::Debug for ObjectGrantToken {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("ObjectGrantToken(<redacted>)")
    }
}

impl Serialize for ObjectGrantToken {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&self.0)
    }
}

impl<'de> Deserialize<'de> for ObjectGrantToken {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self)
    }
}

/// Why a mirror refused (or cut off) a granted fetch. Every refusal means the
/// requester falls back to the orchestrator.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case")]
pub enum ObjectGrantRefusal {
    #[error("the grant names no verifying key this mirror holds")]
    UnknownKey,
    #[error("the grant's signature does not verify")]
    BadSignature,
    #[error("the grant is for another audience")]
    WrongAudience,
    #[error("the grant has expired")]
    Expired,
    #[error("the request carries no proof of possession")]
    ProofMissing,
    #[error("the proof of possession does not match the grant or the request")]
    ProofMismatch,
    #[error("the proof of possession was already used")]
    Replay,
    #[error("the request is outside the grant's scope")]
    ScopeMismatch,
    #[error("the mirror does not hold the wanted commit")]
    NotHeld,
    #[error("the mirror is at capacity")]
    Overloaded,
    #[error("the serve was aborted when the mirror stopped")]
    Aborted,
}

impl ObjectGrantRefusal {
    /// The snake_case code, as serialized and as the fallback header names it.
    pub const fn code(self) -> &'static str {
        match self {
            Self::UnknownKey => "unknown_key",
            Self::BadSignature => "bad_signature",
            Self::WrongAudience => "wrong_audience",
            Self::Expired => "expired",
            Self::ProofMissing => "proof_missing",
            Self::ProofMismatch => "proof_mismatch",
            Self::Replay => "replay",
            Self::ScopeMismatch => "scope_mismatch",
            Self::NotHeld => "not_held",
            Self::Overloaded => "overloaded",
            Self::Aborted => "aborted",
        }
    }
}

impl ObjectGrantRefusal {
    pub const ALL: [Self; 11] = [
        Self::UnknownKey,
        Self::BadSignature,
        Self::WrongAudience,
        Self::Expired,
        Self::ProofMissing,
        Self::ProofMismatch,
        Self::Replay,
        Self::ScopeMismatch,
        Self::NotHeld,
        Self::Overloaded,
        Self::Aborted,
    ];
}

/// Why an executor fell back from a mirror to the orchestrator, as its
/// [`MIRROR_FALLBACK_HEADER`] names it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum MirrorFallbackReason {
    /// The mirror refused the grant and said why.
    Refused(ObjectGrantRefusal),
    /// The mirror could not be reached, or did not answer in time.
    Unreachable,
    /// The stream broke off before its End record.
    Interrupted,
    /// What the mirror sent failed verification.
    Integrity,
    /// The mirror answered outside the protocol.
    Protocol,
}

impl MirrorFallbackReason {
    pub const fn code(self) -> &'static str {
        match self {
            Self::Refused(refusal) => refusal.code(),
            Self::Unreachable => "unreachable",
            Self::Interrupted => "interrupted",
            Self::Integrity => "integrity",
            Self::Protocol => "protocol",
        }
    }

    pub fn from_code(code: &str) -> Option<Self> {
        [
            Self::Unreachable,
            Self::Interrupted,
            Self::Integrity,
            Self::Protocol,
        ]
        .into_iter()
        .chain(ObjectGrantRefusal::ALL.map(Self::Refused))
        .find(|reason| reason.code() == code)
    }

    /// The [`MIRROR_FALLBACK_HEADER`] value naming `grant_id`.
    pub fn header_value(self, grant_id: &str) -> String {
        format!("{grant_id};{}", self.code())
    }

    /// The grant and reason a [`MIRROR_FALLBACK_HEADER`] value names, or
    /// `None` for anything over-long, with a grant id outside
    /// `[A-Za-z0-9._:-]`, or with an unknown code.
    pub fn parse_header(value: &str) -> Option<(String, Self)> {
        if value.len() > MAX_FALLBACK_HEADER_BYTES {
            return None;
        }
        let (grant_id, code) = value.trim().split_once(';')?;
        let grant_id = grant_id.trim();
        if grant_id.is_empty()
            || grant_id.len() > MAX_GRANT_ID_BYTES
            || !grant_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || b"._:-".contains(&byte))
        {
            return None;
        }
        Some((grant_id.to_owned(), Self::from_code(code.trim())?))
    }
}

/// A key a mirror accepts grants under. Every entry is an object-grant key by
/// construction: the set reaches a mirror only through its assignment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct VerifyingKey {
    pub kid: String,
    pub alg: String,
    #[serde(with = "b64url_bytes")]
    pub public_key: Vec<u8>,
}

impl VerifyingKey {
    pub fn ed25519(public_key: Vec<u8>) -> Self {
        Self {
            kid: key_id(&public_key),
            alg: ALG_ED25519.to_owned(),
            public_key,
        }
    }
}

/// A grant's `kid`: the first 16 hex characters of SHA-256(public key).
pub fn key_id(public_key: &[u8]) -> String {
    let mut kid = hex::encode(Sha256::digest(public_key));
    kid.truncate(16);
    kid
}

/// A requester's proof key as an OKP JSON Web Key (RFC 8037).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProofJwk {
    pub kty: String,
    pub crv: String,
    pub x: String,
}

impl ProofJwk {
    pub fn ed25519(public_key: &[u8]) -> Self {
        Self {
            kty: "OKP".to_owned(),
            crv: "Ed25519".to_owned(),
            x: URL_SAFE_NO_PAD.encode(public_key),
        }
    }

    /// The RFC 7638 thumbprint: SHA-256 over the required members in
    /// lexicographic order with no whitespace, base64url without padding.
    pub fn thumbprint(&self) -> String {
        #[derive(Serialize)]
        struct Required<'a> {
            crv: &'a str,
            kty: &'a str,
            x: &'a str,
        }
        let canonical = serde_json::to_vec(&Required {
            crv: &self.crv,
            kty: &self.kty,
            x: &self.x,
        })
        .expect("three strings serialize");
        URL_SAFE_NO_PAD.encode(Sha256::digest(canonical))
    }
}

/// The `cnf.jkt` for a registered Ed25519 proof public key.
pub fn proof_key_thumbprint(public_key: &[u8]) -> String {
    ProofJwk::ed25519(public_key).thumbprint()
}

/// The signed body of a `Cairn-Object-Proof` header.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObjectProofClaims {
    pub grant_id: String,
    pub htm: String,
    pub htu_path: String,
    /// Lowercase hex SHA-256 of the exact request body.
    pub body_sha256: String,
    pub iat: i64,
    pub jti: String,
    pub jwk: ProofJwk,
}

/// The request a grant is presented with, as the mirror received it.
#[derive(Debug, Clone, Copy)]
pub struct ObjectFetchPresentation<'a> {
    /// The `Cairn-Object-Proof` header value, if any.
    pub proof: Option<&'a str>,
    pub htm: &'a str,
    pub htu_path: &'a str,
    pub body: &'a [u8],
}

/// A grant that passed every check, for the one request it was presented with.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedObjectGrant {
    pub grant_id: String,
    pub principal: PrincipalRef,
    pub scope: ObjectGrantScope,
    pub request_id: String,
    pub attempt_id: String,
    pub expires_at: i64,
}

/// Seen `(grant_id, jti)` pairs, each kept until its grant can no longer be
/// accepted. Bounded twice: one grant admits at most
/// [`MAX_PROOFS_PER_GRANT`] proofs, refusing more as
/// [`ObjectGrantRefusal::Replay`] since its budget of uses is spent; and when
/// the whole cache is full of live entries it refuses with
/// [`ObjectGrantRefusal::Overloaded`] rather than evicting one, since an
/// evicted entry is a proof that could be replayed.
pub struct ReplayCache {
    capacity: usize,
    seen: Mutex<SeenProofs>,
}

#[derive(Default)]
struct SeenProofs {
    /// Total `jti`s across `grants`.
    len: usize,
    grants: HashMap<String, GrantProofs>,
}

struct GrantProofs {
    retain_until: i64,
    jtis: HashSet<String>,
}

impl SeenProofs {
    fn prune(&mut self, now: i64) {
        self.grants.retain(|_, grant| grant.retain_until >= now);
        self.len = self.grants.values().map(|grant| grant.jtis.len()).sum();
    }
}

impl Default for ReplayCache {
    fn default() -> Self {
        Self::with_capacity(REPLAY_CACHE_CAPACITY)
    }
}

impl ReplayCache {
    pub fn with_capacity(capacity: usize) -> Self {
        Self {
            capacity,
            seen: Mutex::new(SeenProofs::default()),
        }
    }

    pub fn len(&self) -> usize {
        self.lock().len
    }

    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Record a first use of `(grant_id, jti)`, kept until `retain_until`.
    pub fn admit(
        &self,
        grant_id: &str,
        jti: &str,
        retain_until: i64,
        now: i64,
    ) -> Result<(), ObjectGrantRefusal> {
        let mut seen = self.lock();
        if let Some(grant) = seen.grants.get(grant_id) {
            if grant.retain_until < now {
                seen.prune(now);
            } else if grant.jtis.contains(jti) || grant.jtis.len() >= MAX_PROOFS_PER_GRANT {
                return Err(ObjectGrantRefusal::Replay);
            }
        }
        if seen.len >= self.capacity {
            seen.prune(now);
            if seen.len >= self.capacity {
                return Err(ObjectGrantRefusal::Overloaded);
            }
        }
        let grant = seen
            .grants
            .entry(grant_id.to_owned())
            .or_insert_with(|| GrantProofs {
                retain_until,
                jtis: HashSet::new(),
            });
        grant.retain_until = grant.retain_until.max(retain_until);
        grant.jtis.insert(jti.to_owned());
        seen.len += 1;
        Ok(())
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, SeenProofs> {
        // A panic mid-insert leaves a map that is still a valid set of seen
        // proofs; refusing every later request would be worse.
        self.seen
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

/// The JSON body of `POST /objects/v1/fetch`, which is the orchestrator's
/// `/api/executor/objects/fetch` body unchanged.
#[cfg(any(test, feature = "pq-sig"))]
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct FetchBody {
    coordinate: ObjectTransferCoordinate,
    want_commit: String,
}

/// Split `b64url(payload).b64url(sig)` into its decoded halves.
fn split_signed(text: &str) -> Option<(Vec<u8>, Vec<u8>)> {
    if text.len() > MAX_TOKEN_BYTES {
        return None;
    }
    let (payload, signature) = text.split_once('.')?;
    if signature.contains('.') {
        return None;
    }
    Some((
        URL_SAFE_NO_PAD.decode(payload).ok()?,
        URL_SAFE_NO_PAD.decode(signature).ok()?,
    ))
}

#[cfg(any(test, feature = "pq-sig"))]
fn join_signed(payload: &[u8], signature: &[u8]) -> String {
    format!(
        "{}.{}",
        URL_SAFE_NO_PAD.encode(payload),
        URL_SAFE_NO_PAD.encode(signature)
    )
}

#[cfg(any(test, feature = "pq-sig"))]
fn domain_message(domain: &[u8], payload: &[u8]) -> Vec<u8> {
    let mut message = Vec::with_capacity(domain.len() + payload.len());
    message.extend_from_slice(domain);
    message.extend_from_slice(payload);
    message
}

pub(crate) mod b64url_bytes {
    use base64::{engine::general_purpose::URL_SAFE_NO_PAD, Engine as _};

    pub fn serialize<S: serde::Serializer>(bytes: &[u8], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(&URL_SAFE_NO_PAD.encode(bytes))
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Vec<u8>, D::Error> {
        let text = <String as serde::Deserialize>::deserialize(deserializer)?;
        URL_SAFE_NO_PAD
            .decode(text)
            .map_err(serde::de::Error::custom)
    }
}

#[cfg(any(test, feature = "pq-sig"))]
pub use crypto::{verify_object_fetch, ObjectGrantError, ObjectGrantSigner, ObjectProofKey};

#[cfg(any(test, feature = "pq-sig"))]
mod crypto {
    use super::*;
    use crate::pq::sig::{self, SigAlg, SigningKey, SEED_LEN};
    use zeroize::Zeroizing;

    #[derive(Debug, thiserror::Error)]
    pub enum ObjectGrantError {
        #[error(transparent)]
        Sig(#[from] sig::SigError),
        #[error("the claims could not be encoded: {0}")]
        Encode(String),
    }

    /// The signature algorithm a grant's `alg` (and its key entry's) names.
    fn grant_alg(name: &str) -> Option<SigAlg> {
        (name == ALG_ED25519).then_some(SigAlg::Ed25519)
    }

    fn encode<T: Serialize>(value: &T) -> Result<Vec<u8>, ObjectGrantError> {
        serde_json::to_vec(value).map_err(|error| ObjectGrantError::Encode(error.to_string()))
    }

    fn unix_now() -> i64 {
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| i64::try_from(elapsed.as_secs()).unwrap_or(i64::MAX))
            .unwrap_or(0)
    }

    /// The orchestrator's grant-signing key.
    pub struct ObjectGrantSigner {
        pub(super) key: SigningKey,
        kid: String,
    }

    impl ObjectGrantSigner {
        /// The signer for a 32-byte Ed25519 seed. The caller owns (and
        /// zeroizes) the seed; the key pair zeroizes itself on drop.
        pub fn from_seed(seed: &[u8]) -> Result<Self, ObjectGrantError> {
            let key = SigningKey::from_seed(SigAlg::Ed25519, seed)?;
            let kid = key_id(&key.public_key());
            Ok(Self { key, kid })
        }

        pub fn kid(&self) -> &str {
            &self.kid
        }

        pub fn public_key(&self) -> Vec<u8> {
            self.key.public_key()
        }

        /// The entry a mirror verifies this signer's grants under.
        pub fn verifying_key(&self) -> VerifyingKey {
            VerifyingKey::ed25519(self.public_key())
        }

        pub fn mint(
            &self,
            grant: UnsignedObjectGrant,
        ) -> Result<ObjectGrantToken, ObjectGrantError> {
            let claims = ObjectGrantClaims {
                v: GRANT_VERSION,
                grant_id: grant.grant_id,
                kid: self.kid.clone(),
                alg: ALG_ED25519.to_owned(),
                purpose: GRANT_PURPOSE.to_owned(),
                issuer: grant.issuer,
                audience: grant.audience,
                principal: grant.principal,
                cnf: ObjectGrantConfirmation { jkt: grant.jkt },
                scope: grant.scope,
                request_id: grant.request_id,
                attempt_id: grant.attempt_id,
                issued_at: grant.issued_at,
                expires_at: grant.expires_at,
            };
            let claims = encode(&claims)?;
            let signature = self.key.sign(&domain_message(GRANT_DOMAIN, &claims))?;
            Ok(ObjectGrantToken(join_signed(&claims, &signature)))
        }
    }

    /// A requester's proof-of-possession key. The seed is the whole secret;
    /// the caller persists [`Self::seed`] and nothing else.
    pub struct ObjectProofKey {
        seed: Zeroizing<[u8; SEED_LEN]>,
        key: SigningKey,
    }

    impl ObjectProofKey {
        pub fn generate() -> Result<Self, ObjectGrantError> {
            let seed = sig::generate_seed()?;
            Self::from_seed(seed.as_ref())
        }

        pub fn from_seed(seed: &[u8]) -> Result<Self, ObjectGrantError> {
            let key = SigningKey::from_seed(SigAlg::Ed25519, seed)?;
            let mut owned = Zeroizing::new([0_u8; SEED_LEN]);
            owned.copy_from_slice(seed);
            Ok(Self { seed: owned, key })
        }

        /// The seed bytes, for the caller to persist.
        pub fn seed(&self) -> &[u8; SEED_LEN] {
            &self.seed
        }

        pub fn public_key(&self) -> Vec<u8> {
            self.key.public_key()
        }

        pub fn public_jwk(&self) -> ProofJwk {
            ProofJwk::ed25519(&self.public_key())
        }

        pub fn thumbprint(&self) -> String {
            self.public_jwk().thumbprint()
        }

        /// A fresh `Cairn-Object-Proof` header value for one request.
        pub fn prove(
            &self,
            grant_id: &str,
            htm: &str,
            htu_path: &str,
            body: &[u8],
        ) -> Result<String, ObjectGrantError> {
            self.prove_at(grant_id, htm, htu_path, body, unix_now())
        }

        /// [`Self::prove`] at a stated `iat`.
        pub fn prove_at(
            &self,
            grant_id: &str,
            htm: &str,
            htu_path: &str,
            body: &[u8],
            iat: i64,
        ) -> Result<String, ObjectGrantError> {
            let claims = ObjectProofClaims {
                grant_id: grant_id.to_owned(),
                htm: htm.to_owned(),
                htu_path: htu_path.to_owned(),
                body_sha256: hex::encode(Sha256::digest(body)),
                iat,
                jti: uuid::Uuid::new_v4().to_string(),
                jwk: self.public_jwk(),
            };
            self.sign_proof(&claims)
        }

        pub(super) fn sign_proof(
            &self,
            claims: &ObjectProofClaims,
        ) -> Result<String, ObjectGrantError> {
            let claims = encode(claims)?;
            let signature = self.key.sign(&domain_message(PROOF_DOMAIN, &claims))?;
            Ok(join_signed(&claims, &signature))
        }
    }

    /// Verify a granted object fetch: key, signature, audience, expiry, proof
    /// binding, proof freshness, request match, scope, and only then replay,
    /// so a request refused for what it asks never spends a replay-cache
    /// entry. `now` is Unix seconds.
    pub fn verify_object_fetch(
        keys: &[VerifyingKey],
        own_audience: &PrincipalRef,
        token: &ObjectGrantToken,
        request: &ObjectFetchPresentation<'_>,
        now: i64,
        replay: &ReplayCache,
    ) -> Result<VerifiedObjectGrant, ObjectGrantRefusal> {
        use ObjectGrantRefusal::*;

        let (claims_bytes, signature) = split_signed(token.expose()).ok_or(BadSignature)?;
        let claims: ObjectGrantClaims =
            serde_json::from_slice(&claims_bytes).map_err(|_| BadSignature)?;

        // 1. The key entry selects the algorithm, and the grant must agree.
        let key = keys
            .iter()
            .find(|key| key.kid == claims.kid)
            .ok_or(UnknownKey)?;
        if key.alg != claims.alg {
            return Err(UnknownKey);
        }
        let alg = grant_alg(&key.alg).ok_or(UnknownKey)?;

        // 2.
        sig::verify(
            alg,
            &key.public_key,
            &domain_message(GRANT_DOMAIN, &claims_bytes),
            &signature,
        )
        .map_err(|_| BadSignature)?;
        if claims.v != GRANT_VERSION || claims.purpose != GRANT_PURPOSE {
            return Err(BadSignature);
        }

        // 3.
        if &claims.audience != own_audience {
            return Err(WrongAudience);
        }

        // 4.
        if now > claims.expires_at.saturating_add(EXPIRY_SKEW_SECS) {
            return Err(Expired);
        }

        // 5. The proof is signed by the key the grant confirms.
        let proof_header = request.proof.ok_or(ProofMissing)?;
        let (proof_bytes, proof_signature) = split_signed(proof_header).ok_or(ProofMismatch)?;
        let proof: ObjectProofClaims =
            serde_json::from_slice(&proof_bytes).map_err(|_| ProofMismatch)?;
        if proof.jwk.kty != "OKP" || proof.jwk.crv != "Ed25519" {
            return Err(ProofMismatch);
        }
        if proof.jwk.thumbprint() != claims.cnf.jkt {
            return Err(ProofMismatch);
        }
        let proof_key = URL_SAFE_NO_PAD
            .decode(&proof.jwk.x)
            .map_err(|_| ProofMismatch)?;
        sig::verify(
            SigAlg::Ed25519,
            &proof_key,
            &domain_message(PROOF_DOMAIN, &proof_bytes),
            &proof_signature,
        )
        .map_err(|_| ProofMismatch)?;
        if proof.grant_id != claims.grant_id {
            return Err(ProofMismatch);
        }

        // 6.
        if now.abs_diff(proof.iat) > PROOF_IAT_WINDOW_SECS.unsigned_abs() {
            return Err(ProofMismatch);
        }

        // 7.
        if proof.htm != request.htm
            || proof.htu_path != request.htu_path
            || proof.body_sha256 != hex::encode(Sha256::digest(request.body))
        {
            return Err(ProofMismatch);
        }

        // 8.
        let ObjectGrantScope::FetchCommit {
            repository,
            want_commit,
        } = &claims.scope
        else {
            return Err(ScopeMismatch);
        };
        let body: FetchBody = serde_json::from_slice(request.body).map_err(|_| ScopeMismatch)?;
        if &body.coordinate.repository != repository || &body.want_commit != want_commit {
            return Err(ScopeMismatch);
        }

        // 9. Kept until the grant itself can no longer be accepted.
        if proof.jti.is_empty() || proof.jti.len() > MAX_JTI_BYTES {
            return Err(ProofMismatch);
        }
        replay.admit(
            &claims.grant_id,
            &proof.jti,
            claims.expires_at.saturating_add(EXPIRY_SKEW_SECS),
            now,
        )?;

        Ok(VerifiedObjectGrant {
            grant_id: claims.grant_id,
            principal: claims.principal,
            scope: claims.scope,
            request_id: claims.request_id,
            attempt_id: claims.attempt_id,
            expires_at: claims.expires_at,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::executor_protocol::GitObjectFormat;
    use ObjectGrantRefusal::*;

    const NOW: i64 = 1_800_000_000;
    const WANT: &str = "0123456789abcdef0123456789abcdef01234567";

    fn machine(device_id: &str) -> PrincipalRef {
        PrincipalRef::Machine {
            device_id: device_id.to_owned(),
        }
    }

    fn repository(id: &str) -> RepositoryIdentity {
        RepositoryIdentity {
            project_id: "project-1".to_owned(),
            repository_id: id.to_owned(),
            object_format: GitObjectFormat::Sha1,
        }
    }

    fn body_for(repository: RepositoryIdentity, want: &str) -> Vec<u8> {
        serde_json::to_vec(&serde_json::json!({
            "coordinate": ObjectTransferCoordinate {
                repository,
                request_id: "request-1".to_owned(),
                attempt_id: "attempt-1".to_owned(),
                executor_id: "exec-requester".to_owned(),
                connection_generation: 3,
            },
            "wantCommit": want,
            "haveCommits": [],
        }))
        .unwrap()
    }

    struct Fixture {
        signer: ObjectGrantSigner,
        proof_key: ObjectProofKey,
        keys: Vec<VerifyingKey>,
        mirror: PrincipalRef,
        replay: ReplayCache,
        body: Vec<u8>,
    }

    impl Fixture {
        fn new() -> Self {
            let signer = ObjectGrantSigner::from_seed(&[7_u8; 32]).unwrap();
            let keys = vec![signer.verifying_key()];
            Self {
                signer,
                proof_key: ObjectProofKey::generate().unwrap(),
                keys,
                mirror: machine("mirror-device"),
                replay: ReplayCache::default(),
                body: body_for(repository("repo-1"), WANT),
            }
        }

        fn unsigned(&self) -> UnsignedObjectGrant {
            UnsignedObjectGrant {
                grant_id: "grant-1".to_owned(),
                issuer: machine("orchestrator-device"),
                audience: self.mirror.clone(),
                principal: machine("requester-device"),
                jkt: self.proof_key.thumbprint(),
                scope: ObjectGrantScope::FetchCommit {
                    repository: repository("repo-1"),
                    want_commit: WANT.to_owned(),
                },
                request_id: "request-1".to_owned(),
                attempt_id: "attempt-1".to_owned(),
                issued_at: NOW,
                expires_at: NOW + GRANT_TTL_SECS,
            }
        }

        fn token(&self) -> ObjectGrantToken {
            self.signer.mint(self.unsigned()).unwrap()
        }

        fn proof(&self) -> String {
            self.proof_key
                .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &self.body, NOW)
                .unwrap()
        }

        fn verify_with(
            &self,
            token: &ObjectGrantToken,
            proof: Option<&str>,
            body: &[u8],
            now: i64,
        ) -> Result<VerifiedObjectGrant, ObjectGrantRefusal> {
            verify_object_fetch(
                &self.keys,
                &self.mirror,
                token,
                &ObjectFetchPresentation {
                    proof,
                    htm: FETCH_METHOD,
                    htu_path: FETCH_PATH,
                    body,
                },
                now,
                &self.replay,
            )
        }

        fn verify(
            &self,
            token: &ObjectGrantToken,
        ) -> Result<VerifiedObjectGrant, ObjectGrantRefusal> {
            self.verify_with(token, Some(&self.proof()), &self.body, NOW)
        }
    }

    #[test]
    fn a_minted_grant_with_its_proof_round_trips() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let verified = fixture.verify(&token).unwrap();
        assert_eq!(verified.grant_id, "grant-1");
        assert_eq!(verified.principal, machine("requester-device"));
        assert_eq!(verified.scope, fixture.unsigned().scope);
        assert_eq!(verified.expires_at, NOW + GRANT_TTL_SECS);

        let claims = token.unverified_claims().unwrap();
        assert_eq!(claims.kid, fixture.signer.kid());
        assert_eq!(claims.kid.len(), 16);
        assert_eq!(claims.alg, ALG_ED25519);
        assert_eq!(claims.purpose, GRANT_PURPOSE);

        let header = format!("{AUTHORIZATION_SCHEME} {}", token.expose());
        assert_eq!(
            ObjectGrantToken::from_authorization(&header),
            Some(token.clone())
        );
        assert_eq!(ObjectGrantToken::from_authorization("Bearer abc"), None);

        let wire = serde_json::to_string(&token).unwrap();
        let back: ObjectGrantToken = serde_json::from_str(&wire).unwrap();
        assert_eq!(back, token);
    }

    #[test]
    fn the_proof_key_survives_its_seed_and_thumbprints_per_rfc_7638() {
        let key = ObjectProofKey::generate().unwrap();
        let reloaded = ObjectProofKey::from_seed(key.seed()).unwrap();
        assert_eq!(reloaded.public_key(), key.public_key());
        assert_eq!(reloaded.thumbprint(), key.thumbprint());
        assert_eq!(proof_key_thumbprint(&key.public_key()), key.thumbprint());

        // RFC 8037 appendix A.3's Ed25519 key and its thumbprint.
        let jwk = ProofJwk {
            kty: "OKP".to_owned(),
            crv: "Ed25519".to_owned(),
            x: "11qYAYKxCrfVS_7TyWQHOg7hcvPapiMlrwIaaPcHURo".to_owned(),
        };
        assert_eq!(
            jwk.thumbprint(),
            "kPrK_qmxVWaYVA9wwBF6Iuo3vVzz7TxHCTwXBygrS4k"
        );
    }

    #[test]
    fn a_forged_or_tampered_grant_is_a_bad_signature() {
        let fixture = Fixture::new();
        let forger = ObjectGrantSigner::from_seed(&[9_u8; 32]).unwrap();
        // Same kid, different key: re-sign the honest claims with the forger.
        let honest = fixture.token();
        let (claims, signature) = split_signed(honest.expose()).unwrap();
        let forged_sig = forger
            .key
            .sign(&domain_message(GRANT_DOMAIN, &claims))
            .unwrap();
        let forged = ObjectGrantToken(join_signed(&claims, &forged_sig));
        assert_eq!(fixture.verify(&forged), Err(BadSignature));

        // A longer lifetime under the original signature.
        let mut widened: ObjectGrantClaims = serde_json::from_slice(&claims).unwrap();
        widened.expires_at += 3_600;
        let tampered = ObjectGrantToken(join_signed(
            &serde_json::to_vec(&widened).unwrap(),
            &signature,
        ));
        assert_eq!(fixture.verify(&tampered), Err(BadSignature));

        assert_eq!(
            fixture.verify(&ObjectGrantToken("not-a-token".to_owned())),
            Err(BadSignature)
        );
    }

    #[test]
    fn an_unknown_kid_or_disagreeing_alg_is_an_unknown_key() {
        let fixture = Fixture::new();
        let other = ObjectGrantSigner::from_seed(&[9_u8; 32]).unwrap();
        assert_eq!(
            fixture.verify(&other.mint(fixture.unsigned()).unwrap()),
            Err(UnknownKey)
        );

        let mut keys = fixture.keys.clone();
        keys[0].alg = "ml-dsa-65".to_owned();
        let refused = verify_object_fetch(
            &keys,
            &fixture.mirror,
            &fixture.token(),
            &ObjectFetchPresentation {
                proof: Some(&fixture.proof()),
                htm: FETCH_METHOD,
                htu_path: FETCH_PATH,
                body: &fixture.body,
            },
            NOW,
            &fixture.replay,
        );
        assert_eq!(refused, Err(UnknownKey));
    }

    #[test]
    fn a_grant_for_another_mirror_is_the_wrong_audience() {
        let fixture = Fixture::new();
        let mut unsigned = fixture.unsigned();
        unsigned.audience = machine("other-mirror");
        let token = fixture.signer.mint(unsigned).unwrap();
        assert_eq!(fixture.verify(&token), Err(WrongAudience));
    }

    #[test]
    fn expiry_allows_thirty_seconds_of_skew_and_no_more() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let expires = NOW + GRANT_TTL_SECS;
        let late = |now: i64| {
            let proof = fixture
                .proof_key
                .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &fixture.body, now)
                .unwrap();
            fixture.verify_with(&token, Some(&proof), &fixture.body, now)
        };
        assert!(late(expires + EXPIRY_SKEW_SECS).is_ok());
        assert_eq!(late(expires + EXPIRY_SKEW_SECS + 1), Err(Expired));
    }

    #[test]
    fn a_proof_from_another_executors_key_is_a_mismatch() {
        let fixture = Fixture::new();
        let intruder = ObjectProofKey::generate().unwrap();
        let proof = intruder
            .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &fixture.body, NOW)
            .unwrap();
        assert_eq!(
            fixture.verify_with(&fixture.token(), Some(&proof), &fixture.body, NOW),
            Err(ProofMismatch)
        );

        // The intruder's signature over a proof naming the grantee's key.
        let mut claims: ObjectProofClaims = {
            let (bytes, _) = split_signed(&fixture.proof()).unwrap();
            serde_json::from_slice(&bytes).unwrap()
        };
        claims.jti = "fresh".to_owned();
        let borrowed_jwk = intruder.sign_proof(&claims).unwrap();
        assert_eq!(
            fixture.verify_with(&fixture.token(), Some(&borrowed_jwk), &fixture.body, NOW),
            Err(ProofMismatch)
        );
    }

    #[test]
    fn a_missing_proof_is_refused() {
        let fixture = Fixture::new();
        assert_eq!(
            fixture.verify_with(&fixture.token(), None, &fixture.body, NOW),
            Err(ProofMissing)
        );
    }

    #[test]
    fn a_stale_or_future_proof_is_a_mismatch() {
        let fixture = Fixture::new();
        for iat in [
            NOW - PROOF_IAT_WINDOW_SECS - 1,
            NOW + PROOF_IAT_WINDOW_SECS + 1,
        ] {
            let proof = fixture
                .proof_key
                .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &fixture.body, iat)
                .unwrap();
            assert_eq!(
                fixture.verify_with(&fixture.token(), Some(&proof), &fixture.body, NOW),
                Err(ProofMismatch)
            );
        }
    }

    #[test]
    fn a_replayed_proof_is_refused() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let proof = fixture.proof();
        assert!(fixture
            .verify_with(&token, Some(&proof), &fixture.body, NOW)
            .is_ok());
        assert_eq!(
            fixture.verify_with(&token, Some(&proof), &fixture.body, NOW),
            Err(Replay)
        );
        // A fresh proof for the same grant is a new request.
        assert!(fixture.verify(&token).is_ok());
    }

    #[test]
    fn a_proof_for_another_body_method_or_path_is_a_mismatch() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let other_body = body_for(repository("repo-1"), &"f".repeat(40));
        assert_eq!(
            fixture.verify_with(&token, Some(&fixture.proof()), &other_body, NOW),
            Err(ProofMismatch)
        );
        for (htm, path) in [("GET", FETCH_PATH), (FETCH_METHOD, "/objects/v1/other")] {
            let proof = fixture
                .proof_key
                .prove_at("grant-1", htm, path, &fixture.body, NOW)
                .unwrap();
            assert_eq!(
                fixture.verify_with(&token, Some(&proof), &fixture.body, NOW),
                Err(ProofMismatch)
            );
        }
        let proof = fixture
            .proof_key
            .prove_at("grant-2", FETCH_METHOD, FETCH_PATH, &fixture.body, NOW)
            .unwrap();
        assert_eq!(
            fixture.verify_with(&token, Some(&proof), &fixture.body, NOW),
            Err(ProofMismatch)
        );
    }

    #[test]
    fn a_request_outside_the_scope_is_a_scope_mismatch() {
        let fixture = Fixture::new();
        let token = fixture.token();
        for body in [
            body_for(repository("repo-1"), &"f".repeat(40)),
            body_for(repository("repo-2"), WANT),
            b"{}".to_vec(),
        ] {
            let proof = fixture
                .proof_key
                .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &body, NOW)
                .unwrap();
            assert_eq!(
                fixture.verify_with(&token, Some(&proof), &body, NOW),
                Err(ScopeMismatch)
            );
        }

        for scope in [
            ObjectGrantScope::UploadDelta {
                repository: repository("repo-1"),
            },
            ObjectGrantScope::ReadBlob {
                sha256: "a".repeat(64),
            },
        ] {
            let mut unsigned = fixture.unsigned();
            unsigned.scope = scope;
            let reserved = fixture.signer.mint(unsigned).unwrap();
            assert_eq!(fixture.verify(&reserved), Err(ScopeMismatch));
        }
    }

    #[test]
    fn a_full_replay_cache_refuses_instead_of_evicting() {
        let cache = ReplayCache::with_capacity(2);
        cache.admit("g", "1", NOW + 10, NOW).unwrap();
        cache.admit("g", "2", NOW + 10, NOW).unwrap();
        assert_eq!(cache.admit("g", "3", NOW + 10, NOW), Err(Overloaded));
        assert_eq!(cache.admit("g", "1", NOW + 10, NOW), Err(Replay));
        // Once entries outlive their grant they are pruned to make room.
        cache.admit("g", "3", NOW + 100, NOW + 11).unwrap();
        assert_eq!(cache.len(), 1);

        let fixture = Fixture {
            replay: ReplayCache::with_capacity(1),
            ..Fixture::new()
        };
        let token = fixture.token();
        assert!(fixture.verify(&token).is_ok());
        assert_eq!(fixture.verify(&token), Err(Overloaded));
    }

    #[test]
    fn a_grant_admits_a_bounded_number_of_proofs_and_others_are_unaffected() {
        let fixture = Fixture::new();
        let token = fixture.token();
        for _ in 0..MAX_PROOFS_PER_GRANT {
            assert!(fixture.verify(&token).is_ok());
        }
        assert_eq!(fixture.verify(&token), Err(Replay));
        assert_eq!(fixture.replay.len(), MAX_PROOFS_PER_GRANT);

        let mut unsigned = fixture.unsigned();
        unsigned.grant_id = "grant-2".to_owned();
        let other = fixture.signer.mint(unsigned).unwrap();
        let proof = fixture
            .proof_key
            .prove_at("grant-2", FETCH_METHOD, FETCH_PATH, &fixture.body, NOW)
            .unwrap();
        assert!(fixture
            .verify_with(&other, Some(&proof), &fixture.body, NOW)
            .is_ok());
        assert_eq!(fixture.replay.len(), MAX_PROOFS_PER_GRANT + 1);
    }

    #[test]
    fn a_request_refused_for_its_binding_or_scope_spends_no_replay_entry() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let proof = fixture.proof();
        let other_body = body_for(repository("repo-1"), &"f".repeat(40));
        assert_eq!(
            fixture.verify_with(&token, Some(&proof), &other_body, NOW),
            Err(ProofMismatch)
        );
        let wrong_path = fixture
            .proof_key
            .prove_at("grant-1", FETCH_METHOD, "/elsewhere", &fixture.body, NOW)
            .unwrap();
        assert_eq!(
            fixture.verify_with(&token, Some(&wrong_path), &fixture.body, NOW),
            Err(ProofMismatch)
        );
        let out_of_scope = fixture
            .proof_key
            .prove_at("grant-1", FETCH_METHOD, FETCH_PATH, &other_body, NOW)
            .unwrap();
        assert_eq!(
            fixture.verify_with(&token, Some(&out_of_scope), &other_body, NOW),
            Err(ScopeMismatch)
        );
        assert!(fixture.replay.is_empty());
        // The refused proof's jti was never spent.
        assert!(fixture
            .verify_with(&token, Some(&proof), &fixture.body, NOW)
            .is_ok());
    }

    #[test]
    fn claims_carry_exactly_the_planned_keys_and_no_host_paths() {
        let fixture = Fixture::new();
        let token = fixture.token();
        let (claims, _) = split_signed(token.expose()).unwrap();
        let value: serde_json::Value = serde_json::from_slice(&claims).unwrap();
        let mut keys: Vec<&str> = value
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        let mut expected = vec![
            "v",
            "grant_id",
            "kid",
            "alg",
            "purpose",
            "issuer",
            "audience",
            "principal",
            "cnf",
            "scope",
            "request_id",
            "attempt_id",
            "issued_at",
            "expires_at",
        ];
        keys.sort_unstable();
        expected.sort_unstable();
        assert_eq!(keys, expected);
        // Deterministic and compact: re-encoding yields the signed bytes.
        let reparsed: ObjectGrantClaims = serde_json::from_slice(&claims).unwrap();
        assert_eq!(serde_json::to_vec(&reparsed).unwrap(), claims);
        assert!(!String::from_utf8(claims).unwrap().contains('/'));

        // The proof names only the route path, never a host path.
        let (proof, _) = split_signed(&fixture.proof()).unwrap();
        let proof: ObjectProofClaims = serde_json::from_slice(&proof).unwrap();
        assert_eq!(proof.htu_path, FETCH_PATH);
        let mut rest = serde_json::to_value(&proof).unwrap();
        rest.as_object_mut().unwrap().remove("htu_path");
        assert!(!rest.to_string().contains('/'));
    }

    #[test]
    fn the_token_debug_hides_the_token() {
        let token = Fixture::new().token();
        let debug = format!("{token:?}");
        assert!(!debug.contains(token.expose()));
        assert!(!debug.contains(token.expose().split('.').next().unwrap()));
    }

    #[test]
    fn refusals_serialize_as_their_snake_case_codes() {
        for refusal in [
            UnknownKey,
            BadSignature,
            WrongAudience,
            Expired,
            ProofMissing,
            ProofMismatch,
            Replay,
            ScopeMismatch,
            NotHeld,
            Overloaded,
            Aborted,
        ] {
            assert_eq!(
                serde_json::to_value(refusal).unwrap(),
                serde_json::Value::String(refusal.code().to_owned())
            );
            assert!(!refusal.to_string().is_empty());
        }
    }

    #[test]
    fn a_fallback_header_round_trips_and_anything_malformed_is_none() {
        let reasons = ObjectGrantRefusal::ALL
            .map(MirrorFallbackReason::Refused)
            .into_iter()
            .chain([
                MirrorFallbackReason::Unreachable,
                MirrorFallbackReason::Interrupted,
                MirrorFallbackReason::Integrity,
                MirrorFallbackReason::Protocol,
            ]);
        for reason in reasons {
            let value = reason.header_value("0190a1b2-c3d4");
            assert_eq!(
                MirrorFallbackReason::parse_header(&value),
                Some(("0190a1b2-c3d4".to_owned(), reason))
            );
        }
        let long_id = "g".repeat(MAX_GRANT_ID_BYTES + 1);
        for malformed in [
            "",
            "grant",
            ";not_held",
            "grant;",
            "grant;no_such_code",
            "gr ant;not_held",
            "grant/../x;not_held",
            &format!("{long_id};not_held"),
            &format!("grant;{}", " ".repeat(MAX_FALLBACK_HEADER_BYTES)),
        ] {
            assert_eq!(
                MirrorFallbackReason::parse_header(malformed),
                None,
                "{malformed:?}"
            );
        }
    }
}
