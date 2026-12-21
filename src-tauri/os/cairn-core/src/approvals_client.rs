use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use cairn_common::approvals::{
    ApprovalChallenge, ApprovalOutcome, BaseMergeIntentV2, ServiceApprovalAssertion,
};
use cairn_common::identity::ProofAlgorithm;
use reqwest::header::{HeaderMap, HeaderValue, AUTHORIZATION};
use serde::{Deserialize, Serialize};

use cairn_core_base::api::{ApiConfig, RunnerCredential};
use cairn_core_base::services::{HttpClient, HttpResponse};

pub const ASSERTION_TYP: &str = "cairn-approval+jwt";

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ApprovalsError {
    Unreachable(String),
    Refused { status: u16, message: String },
}

impl std::fmt::Display for ApprovalsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Unreachable(detail) => {
                write!(f, "the approvals service is unreachable ({detail})")
            }
            Self::Refused { status, message } => {
                write!(f, "the approvals service refused ({status}): {message}")
            }
        }
    }
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ApprovalAdvisory {
    pub pull_request_title: Option<String>,
    pub pull_request_summary: Option<String>,
    pub checks: Option<ApprovalCheckCounts>,
}

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ApprovalCheckCounts {
    pub passed: u32,
    pub failed: u32,
    pub pending: u32,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IssuedChallenge {
    pub challenge: ApprovalChallenge,
    pub assertion_issuer: String,
    pub records_proof_algorithms: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ChallengeStatus {
    pub challenge_id: String,
    pub state: ApprovalOutcome,
    pub intent_digest_sha256: String,
    pub service_assertion: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EnrollmentState {
    Live,
    Revoked,
    Reset,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnrollmentStanding {
    pub enrollment_id: String,
    pub installation_id: String,
    pub user_id: String,
    pub state: EnrollmentState,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct EnrollmentSummary {
    pub enrollment_id: String,
    pub installation_id: String,
    pub user_id: String,
    pub user_name: String,
    pub device_label: Option<String>,
    pub created_at: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ClaimOutcome {
    Claimed,
    AlreadyClaimed,
    Unavailable,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum CompletionOutcome {
    Succeeded,
    Failed,
    Indeterminate,
    Violation,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReportOutcome {
    Recorded,
    AlreadyRecorded,
    Unavailable,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InvalidationOutcome {
    Stale,
    AlreadyStale,
    Unavailable,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct IssueDto {
    challenge_id: String,
    nonce: String,
    intent_digest_sha256: String,
    issued_at: String,
    policy_id: String,
    policy_version: u32,
    audience: String,
    #[allow(dead_code)]
    advisory: Option<serde_json::Value>,
    assertion_issuer: String,
    #[serde(default)]
    records_proof_algorithms: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct StatusDto {
    challenge_id: String,
    state: ApprovalOutcome,
    intent_digest_sha256: String,
    service_assertion: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct EnrollmentsDto {
    enrollments: Vec<EnrollmentSummary>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClaimDto {
    status: String,
    #[allow(dead_code)]
    service_assertion_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ReportDto {
    status: String,
    #[allow(dead_code)]
    outcome: CompletionOutcomeDto,
}

#[derive(Deserialize)]
#[serde(rename_all = "snake_case")]
enum CompletionOutcomeDto {
    Succeeded,
    Failed,
    Indeterminate,
    Violation,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct InvalidationDto {
    status: String,
}

#[derive(Deserialize)]
struct ErrorDto {
    error: String,
}

fn rfc3339_seconds(field: &str, value: &str) -> Result<i64, ApprovalsError> {
    chrono::DateTime::parse_from_rfc3339(value)
        .map(|instant| instant.timestamp())
        .map_err(|_| ApprovalsError::Unreachable(format!("{field} is not an RFC 3339 time")))
}

fn digest_bytes(value: &str) -> Result<[u8; 32], ApprovalsError> {
    let invalid = || ApprovalsError::Unreachable("intent digest is not SHA-256 hex".to_string());
    if value.len() != 64 || !value.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(invalid());
    }
    let mut out = [0u8; 32];
    for (index, chunk) in value.as_bytes().chunks(2).enumerate() {
        let pair = std::str::from_utf8(chunk).map_err(|_| invalid())?;
        out[index] = u8::from_str_radix(pair, 16).map_err(|_| invalid())?;
    }
    Ok(out)
}

pub fn digest_hex(digest: &[u8; 32]) -> String {
    digest.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn path_id(value: &str) -> Result<&str, ApprovalsError> {
    let safe = !value.is_empty()
        && value.len() <= 128
        && value
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-');
    if safe {
        Ok(value)
    } else {
        Err(ApprovalsError::Refused {
            status: 0,
            message: format!("{value:?} is not an approvals-service identifier"),
        })
    }
}

fn decode<T: serde::de::DeserializeOwned>(
    what: &str,
    response: &HttpResponse,
) -> Result<T, ApprovalsError> {
    serde_json::from_slice(&response.body)
        .map_err(|error| ApprovalsError::Unreachable(format!("{what} did not decode: {error}")))
}

#[derive(Debug, Default)]
pub struct ApprovalKeys(Mutex<HashMap<String, Vec<String>>>);

impl ApprovalKeys {
    fn get(&self, base: &str) -> Option<Vec<String>> {
        self.0.lock().ok().and_then(|keys| keys.get(base).cloned())
    }

    fn insert(&self, base: String, keys: Vec<String>) {
        if let Ok(mut cache) = self.0.lock() {
            cache.insert(base, keys);
        }
    }
}

pub struct ApprovalsClient<'a> {
    http: &'a dyn HttpClient,
    keys: Arc<ApprovalKeys>,
    api: ApiConfig,
    credential: RunnerCredential,
}

impl<'a> ApprovalsClient<'a> {
    pub fn new(
        http: &'a dyn HttpClient,
        keys: Arc<ApprovalKeys>,
        api: ApiConfig,
        credential: RunnerCredential,
    ) -> Self {
        Self {
            http,
            keys,
            api,
            credential,
        }
    }

    pub fn credential(&self) -> &RunnerCredential {
        &self.credential
    }

    fn headers(&self) -> HeaderMap {
        let mut headers = HeaderMap::new();
        if let Ok(value) = HeaderValue::from_str(&format!("Bearer {}", self.credential.token())) {
            headers.insert(AUTHORIZATION, value);
        }
        headers
    }

    async fn send(
        &self,
        path: &str,
        body: Option<serde_json::Value>,
    ) -> Result<HttpResponse, ApprovalsError> {
        let url = self.api.approvals_url(path);
        let response = match body {
            Some(body) => self.http.post(&url, body, self.headers()).await,
            None => self.http.get(&url, self.headers()).await,
        }
        .map_err(|error| ApprovalsError::Unreachable(error.detail))?;
        if response.status >= 500 || response.status < 200 || (300..400).contains(&response.status)
        {
            return Err(ApprovalsError::Unreachable(format!(
                "status {}",
                response.status
            )));
        }
        Ok(response)
    }

    fn refused(response: &HttpResponse) -> ApprovalsError {
        let message = serde_json::from_slice::<ErrorDto>(&response.body)
            .map(|body| body.error)
            .unwrap_or_else(|_| String::from_utf8_lossy(&response.body).into_owned());
        ApprovalsError::Refused {
            status: response.status,
            message,
        }
    }

    pub async fn issue(
        &self,
        intent: &BaseMergeIntentV2,
        advisory: &ApprovalAdvisory,
    ) -> Result<IssuedChallenge, ApprovalsError> {
        // WHY: `recordsProofAlgorithms` asks for the assertion's `phone_proof_algorithm` claim
        // and the appearance's `algorithms`; without it the service mints the legacy shape, and
        // a service from before the fields ignores it.
        let body = serde_json::json!({
            "intent": intent,
            "advisory": advisory,
            "recordsProofAlgorithms": true,
        });
        let response = self.send("challenges", Some(body)).await?;
        if response.status != 201 {
            return Err(Self::refused(&response));
        }
        let dto: IssueDto = decode("the issued challenge", &response)?;
        let challenge = ApprovalChallenge {
            challenge_id: dto.challenge_id,
            nonce: dto.nonce,
            intent_digest_sha256: digest_bytes(&dto.intent_digest_sha256)?,
            issued_at: rfc3339_seconds("issuedAt", &dto.issued_at)?,
            policy_id: dto.policy_id,
            policy_version: dto.policy_version,
            audience: dto.audience,
        };
        challenge
            .validate()
            .map_err(|error| ApprovalsError::Unreachable(error.to_string()))?;
        Ok(IssuedChallenge {
            challenge,
            assertion_issuer: dto.assertion_issuer,
            records_proof_algorithms: dto.records_proof_algorithms,
        })
    }

    pub async fn status(&self, challenge_id: &str) -> Result<ChallengeStatus, ApprovalsError> {
        let path = format!("challenges/{}", path_id(challenge_id)?);
        let response = self.send(&path, None).await?;
        if response.status != 200 {
            return Err(Self::refused(&response));
        }
        let dto: StatusDto = decode("the challenge status", &response)?;
        Ok(ChallengeStatus {
            challenge_id: dto.challenge_id,
            state: dto.state,
            intent_digest_sha256: dto.intent_digest_sha256,
            service_assertion: dto.service_assertion,
        })
    }

    pub async fn claim(
        &self,
        challenge_id: &str,
        intent_digest: &str,
        claim_id: &str,
    ) -> Result<ClaimOutcome, ApprovalsError> {
        let path = format!("challenges/{}/claims", path_id(challenge_id)?);
        let body = serde_json::json!({ "intentDigestSha256": intent_digest, "claimId": claim_id });
        let response = self.send(&path, Some(body)).await?;
        match response.status {
            201 | 200 => {
                let dto: ClaimDto = decode("the claim", &response)?;
                match dto.status.as_str() {
                    "claimed" => Ok(ClaimOutcome::Claimed),
                    "already_claimed" => Ok(ClaimOutcome::AlreadyClaimed),
                    other => Err(ApprovalsError::Unreachable(format!(
                        "unknown claim status {other:?}"
                    ))),
                }
            }
            409 => Ok(ClaimOutcome::Unavailable),
            _ => Err(Self::refused(&response)),
        }
    }

    pub async fn complete(
        &self,
        challenge_id: &str,
        intent_digest: &str,
        claim_id: &str,
        report_id: &str,
        outcome: CompletionOutcome,
        evidence: serde_json::Value,
    ) -> Result<ReportOutcome, ApprovalsError> {
        let path = format!("challenges/{}/completions", path_id(challenge_id)?);
        let body = serde_json::json!({
            "intentDigestSha256": intent_digest,
            "claimId": claim_id,
            "reportId": report_id,
            "outcome": outcome,
            "evidence": evidence,
        });
        let response = self.send(&path, Some(body)).await?;
        match response.status {
            201 | 200 => {
                let dto: ReportDto = decode("the completion", &response)?;
                match dto.status.as_str() {
                    "recorded" => Ok(ReportOutcome::Recorded),
                    "already_recorded" => Ok(ReportOutcome::AlreadyRecorded),
                    other => Err(ApprovalsError::Unreachable(format!(
                        "unknown completion status {other:?}"
                    ))),
                }
            }
            409 => Ok(ReportOutcome::Unavailable),
            _ => Err(Self::refused(&response)),
        }
    }

    pub async fn invalidate(
        &self,
        challenge_id: &str,
        intent_digest: &str,
        observed_digest: &str,
    ) -> Result<InvalidationOutcome, ApprovalsError> {
        let path = format!("challenges/{}/invalidations", path_id(challenge_id)?);
        let body = serde_json::json!({
            "intentDigestSha256": intent_digest,
            "observedIntentDigestSha256": observed_digest,
        });
        let response = self.send(&path, Some(body)).await?;
        match response.status {
            201 | 200 => {
                let dto: InvalidationDto = decode("the invalidation", &response)?;
                match dto.status.as_str() {
                    "stale" => Ok(InvalidationOutcome::Stale),
                    "already_stale" => Ok(InvalidationOutcome::AlreadyStale),
                    other => Err(ApprovalsError::Unreachable(format!(
                        "unknown invalidation status {other:?}"
                    ))),
                }
            }
            409 => Ok(InvalidationOutcome::Unavailable),
            _ => Err(Self::refused(&response)),
        }
    }

    pub async fn enrollment(
        &self,
        enrollment_id: &str,
    ) -> Result<Option<EnrollmentStanding>, ApprovalsError> {
        let path = format!("runner/enrollments/{}", path_id(enrollment_id)?);
        let response = self.send(&path, None).await?;
        match response.status {
            200 => decode("the enrollment", &response).map(Some),
            404 => Ok(None),
            _ => Err(Self::refused(&response)),
        }
    }

    pub async fn enrollments(&self) -> Result<Vec<EnrollmentSummary>, ApprovalsError> {
        let response = self.send("runner/enrollments", None).await?;
        if response.status != 200 {
            return Err(Self::refused(&response));
        }
        decode::<EnrollmentsDto>("the enrollment list", &response).map(|dto| dto.enrollments)
    }

    pub async fn jwks(&self) -> Result<Vec<String>, ApprovalsError> {
        let response = self
            .http
            .get(&self.api.jwks_url(), HeaderMap::new())
            .await
            .map_err(|error| ApprovalsError::Unreachable(error.detail))?;
        if response.status != 200 {
            return Err(ApprovalsError::Unreachable(format!(
                "the key set answered {}",
                response.status
            )));
        }
        #[derive(Deserialize)]
        struct Jwks {
            keys: Vec<Jwk>,
        }
        #[derive(Deserialize)]
        struct Jwk {
            kty: String,
            crv: Option<String>,
            x: Option<String>,
        }
        let jwks: Jwks = decode("the key set", &response)?;
        let keys: Vec<String> = jwks
            .keys
            .into_iter()
            .filter(|key| key.kty == "OKP" && key.crv.as_deref() == Some("Ed25519"))
            .filter_map(|key| key.x)
            .collect();
        if keys.is_empty() {
            return Err(ApprovalsError::Unreachable(
                "the key set holds no Ed25519 key".to_string(),
            ));
        }
        Ok(keys)
    }

    pub async fn verify_assertion(
        &self,
        token: &str,
        expected: &AssertionExpectation<'_>,
        now: i64,
    ) -> Result<ServiceApprovalAssertion, AssertionRejection> {
        let base = self.api.base_url().to_string();
        if let Some(keys) = self.keys.get(&base) {
            match verify_service_assertion(token, &keys, expected, now) {
                Err(AssertionRejection::InvalidSignature(_)) => {}
                verdict => return verdict,
            }
        }
        let keys = self
            .jwks()
            .await
            .map_err(|error| AssertionRejection::KeysUnavailable(error.to_string()))?;
        self.keys.insert(base, keys.clone());
        verify_service_assertion(token, &keys, expected, now)
    }
}

#[derive(Debug, Clone)]
pub struct AssertionExpectation<'a> {
    pub issuer: &'a str,
    pub audience: &'a str,
    pub organization: &'a str,
    pub challenge_id: &'a str,
    pub intent_digest: &'a [u8; 32],
    pub enrollment_id: &'a str,
    pub requires_phone_proof_algorithm: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AssertionRejection {
    InvalidSignature(String),
    WrongAudience(String),
    KeysUnavailable(String),
    ClaimsRejected(String),
}

impl AssertionRejection {
    pub fn journal_state(&self) -> ApprovalOutcome {
        match self {
            Self::WrongAudience(_) => ApprovalOutcome::WrongAudience,
            Self::InvalidSignature(_) => ApprovalOutcome::InvalidSignature,
            Self::KeysUnavailable(_) | Self::ClaimsRejected(_) => ApprovalOutcome::Failed,
        }
    }

    pub fn detail(&self) -> &str {
        match self {
            Self::InvalidSignature(detail)
            | Self::WrongAudience(detail)
            | Self::KeysUnavailable(detail)
            | Self::ClaimsRejected(detail) => detail,
        }
    }
}

const CLAIMS_DETAIL_MAX_BYTES: usize = 300;

fn claims_rejected(error: serde_json::Error) -> AssertionRejection {
    let mut detail = format!(
        "the assertion's signature verifies, but its claims do not match this runner's \
         contract: {error}"
    );
    if detail.len() > CLAIMS_DETAIL_MAX_BYTES {
        let mut end = CLAIMS_DETAIL_MAX_BYTES;
        while !detail.is_char_boundary(end) {
            end -= 1;
        }
        detail.truncate(end);
    }
    AssertionRejection::ClaimsRejected(detail)
}

// WHY: approvals key sets hold Ed25519 keys only; once they hold several algorithms this
// must become the algorithm of the key that verified the signature.
const ASSERTION_PROOF_ALGORITHM: ProofAlgorithm = ProofAlgorithm::Ed25519;

pub fn verify_service_assertion(
    token: &str,
    keys: &[String],
    expected: &AssertionExpectation<'_>,
    now: i64,
) -> Result<ServiceApprovalAssertion, AssertionRejection> {
    use jsonwebtoken::{decode, decode_header, Algorithm, DecodingKey, Validation};
    let invalid = |detail: &str| AssertionRejection::InvalidSignature(detail.to_string());
    let header = decode_header(token).map_err(|_| invalid("the assertion is not a JWT"))?;
    if header.alg != Algorithm::EdDSA {
        return Err(invalid("the assertion is not signed with EdDSA"));
    }
    if header.typ.as_deref() != Some(ASSERTION_TYP) {
        return Err(invalid("the assertion is not a cairn-approval+jwt"));
    }
    let mut validation = Validation::new(Algorithm::EdDSA);
    // WHY: the assertion has no expiry: it is attribution evidence the claim spends once.
    // Issue time, issuer and audience are judged below so each failure is named rather than
    // folded into one.
    validation.validate_exp = false;
    validation.validate_nbf = false;
    validation.validate_aud = false;
    validation.required_spec_claims.clear();
    // WHY: the signature first, over claims of any shape, so a strict decoding failure is
    // never mistaken for a forgery.
    let verified = keys
        .iter()
        .filter_map(|x| DecodingKey::from_ed_components(x).ok())
        .find_map(|key| decode::<serde_json::Value>(token, &key, &validation).ok())
        .map(|data| data.claims)
        .ok_or_else(|| invalid("the assertion's signature does not verify"))?;
    let claims: ServiceApprovalAssertion =
        serde_json::from_value(verified).map_err(claims_rejected)?;
    if claims.iat > now + 60 {
        return Err(invalid("the assertion claims to be issued in the future"));
    }
    if claims.iss != expected.issuer || claims.aud != expected.audience {
        return Err(AssertionRejection::WrongAudience(
            "the assertion was minted for another issuer or audience".to_string(),
        ));
    }
    if let cairn_common::identity::PrincipalRef::Human { organization, .. } = &claims.principal {
        if organization.as_deref() != Some(expected.organization) {
            return Err(AssertionRejection::WrongAudience(
                "the assertion names another organization".to_string(),
            ));
        }
    }
    claims
        .validate(
            expected.issuer,
            expected.audience,
            expected.organization,
            expected.challenge_id,
            expected.intent_digest,
        )
        .map_err(|_| invalid("the assertion does not match this challenge's intent"))?;
    if claims.enrollment_id != expected.enrollment_id {
        return Err(invalid(
            "the assertion was approved on a phone other than the one this project selected",
        ));
    }
    if expected.requires_phone_proof_algorithm && claims.phone_proof_algorithm.is_none() {
        return Err(invalid(
            "the assertion omits the phone proof algorithm its challenge was issued to carry",
        ));
    }
    claims
        .with_verified_algorithms(ASSERTION_PROOF_ALGORITHM)
        .map_err(|_| invalid("the assertion's proof algorithms do not match its signature"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_core_base::services::testing::MockHttpClient;
    use jsonwebtoken::{encode, Algorithm, EncodingKey, Header};

    const FIXTURE: &str = include_str!("../../../../fixtures/approvals/runner-routes-v1.json");
    const SEED: &str = "9d61b19deffd5a60ba844af492ec2cc44449c5697b326919703bac031cae7f60";

    fn fixture() -> serde_json::Value {
        serde_json::from_str(FIXTURE).unwrap()
    }

    fn credential() -> RunnerCredential {
        use base64::Engine as _;
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .encode(br#"{"sub":"runner:runner-1","org_id":"org-fixture-1"}"#);
        RunnerCredential::parse(&format!("e30.{payload}.sig")).unwrap()
    }

    fn api() -> ApiConfig {
        ApiConfig {
            base_url: "https://api.fixture.cairn.test".to_string(),
        }
    }

    fn respond(status: u16, body: &serde_json::Value) -> HttpResponse {
        HttpResponse::new(status, body.to_string().into_bytes())
    }

    fn keys() -> Vec<String> {
        vec![fixture()["assertion"]["jwks"]["keys"][0]["x"]
            .as_str()
            .unwrap()
            .to_string()]
    }

    fn digest() -> [u8; 32] {
        digest_bytes(fixture()["intentDigestSha256"].as_str().unwrap()).unwrap()
    }

    fn expectation<'a>(
        fixture: &'a serde_json::Value,
        digest: &'a [u8; 32],
    ) -> AssertionExpectation<'a> {
        let expected = &fixture["assertion"]["expected"];
        AssertionExpectation {
            issuer: expected["issuer"].as_str().unwrap(),
            audience: expected["audience"].as_str().unwrap(),
            organization: expected["organization"].as_str().unwrap(),
            challenge_id: expected["challengeId"].as_str().unwrap(),
            intent_digest: digest,
            enrollment_id: expected["enrollmentId"].as_str().unwrap(),
            requires_phone_proof_algorithm: false,
        }
    }

    fn verify_at(fixture: &serde_json::Value) -> i64 {
        fixture["assertion"]["expected"]["verifyAtEpochSeconds"]
            .as_i64()
            .unwrap()
    }

    fn resign(edit: impl FnOnce(&mut serde_json::Value), header: Header) -> String {
        use base64::Engine as _;
        let jwt = fixture()["assertion"]["jwt"].as_str().unwrap().to_string();
        let payload = jwt.split('.').nth(1).unwrap();
        let mut claims: serde_json::Value = serde_json::from_slice(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD
                .decode(payload)
                .unwrap(),
        )
        .unwrap();
        edit(&mut claims);
        let mut der = hex_bytes("302e020100300506032b657004220420");
        der.extend(hex_bytes(SEED));
        encode(&header, &claims, &EncodingKey::from_ed_der(&der)).unwrap()
    }

    fn hex_bytes(value: &str) -> Vec<u8> {
        (0..value.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
            .collect()
    }

    fn approval_header() -> Header {
        Header {
            typ: Some(ASSERTION_TYP.to_string()),
            ..Header::new(Algorithm::EdDSA)
        }
    }

    #[test]
    fn the_fixture_assertion_verifies_and_carries_the_human_attribution() {
        let fixture = fixture();
        let digest = digest();
        let jwt = fixture["assertion"]["jwt"].as_str().unwrap();
        let claims = verify_service_assertion(
            jwt,
            &keys(),
            &expectation(&fixture, &digest),
            verify_at(&fixture),
        )
        .unwrap();
        assert_eq!(claims.jti, fixture["assertion"]["expected"]["jti"]);
        assert!(matches!(
            claims.principal,
            cairn_common::identity::PrincipalRef::Human { .. }
        ));
        assert_eq!(claims.appearance.principal(), &claims.principal);
        assert_eq!(
            serde_json::to_value(&claims.appearance).unwrap()["verification"]["credential_ref"],
            format!(
                "companion-enrollment/{}",
                fixture["assertion"]["expected"]["enrollmentId"]
                    .as_str()
                    .unwrap()
            )
        );
    }

    #[test]
    fn the_human_appearance_states_the_phone_and_assertion_algorithms() {
        let fixture = fixture();
        let digest = digest();
        let expect = expectation(&fixture, &digest);
        let now = verify_at(&fixture);
        let stated = |claims: &ServiceApprovalAssertion| {
            claims
                .appearance
                .evidence()
                .verification
                .algorithms()
                .to_vec()
        };
        let both = vec![ProofAlgorithm::P256EcdsaSha256, ProofAlgorithm::Ed25519];

        let claims = verify_service_assertion(
            fixture["assertion"]["jwt"].as_str().unwrap(),
            &keys(),
            &expect,
            now,
        )
        .unwrap();
        assert_eq!(
            claims.phone_proof_algorithm,
            Some(ProofAlgorithm::P256EcdsaSha256)
        );
        assert_eq!(stated(&claims), both);
        assert_eq!(
            serde_json::to_value(&claims.appearance).unwrap()["verification"]["algorithms"],
            serde_json::json!(["p256_ecdsa_sha256", "ed25519"])
        );

        let legacy = verify_service_assertion(
            fixture["assertion"]["legacyJwt"].as_str().unwrap(),
            &keys(),
            &expect,
            now,
        )
        .unwrap();
        assert_eq!(legacy.phone_proof_algorithm, None);
        assert_eq!(stated(&legacy), both);

        let declared = AssertionExpectation {
            requires_phone_proof_algorithm: true,
            ..expect.clone()
        };
        verify_service_assertion(
            fixture["assertion"]["jwt"].as_str().unwrap(),
            &keys(),
            &declared,
            now,
        )
        .unwrap();
        let rejection = verify_service_assertion(
            fixture["assertion"]["legacyJwt"].as_str().unwrap(),
            &keys(),
            &declared,
            now,
        )
        .unwrap_err();
        assert_eq!(
            rejection.journal_state(),
            ApprovalOutcome::InvalidSignature,
            "{rejection:?}"
        );
    }

    #[test]
    fn an_altered_or_stripped_phone_proof_algorithm_is_refused() {
        use base64::Engine as _;
        let fixture = fixture();
        let digest = digest();
        let expect = expectation(&fixture, &digest);
        let now = verify_at(&fixture);
        let refused = |token: &str| {
            let rejection = verify_service_assertion(token, &keys(), &expect, now).unwrap_err();
            assert_eq!(
                rejection.journal_state(),
                ApprovalOutcome::InvalidSignature,
                "{rejection:?}"
            );
        };

        let jwt = fixture["assertion"]["jwt"].as_str().unwrap();
        let parts: Vec<&str> = jwt.split('.').collect();
        let engine = base64::engine::general_purpose::URL_SAFE_NO_PAD;
        let mut claims: serde_json::Value =
            serde_json::from_slice(&engine.decode(parts[1]).unwrap()).unwrap();
        claims["phone_proof_algorithm"] = "ml_dsa_65_p256".into();
        claims["appearance"]["verification"]["algorithms"][0] = "ml_dsa_65_p256".into();
        let tampered = format!(
            "{}.{}.{}",
            parts[0],
            engine.encode(serde_json::to_vec(&claims).unwrap()),
            parts[2]
        );
        refused(&tampered);

        for edit in [
            (|c: &mut serde_json::Value| c["phone_proof_algorithm"] = "ml_dsa_65_p256".into())
                as fn(&mut serde_json::Value),
            |c| {
                c.as_object_mut().unwrap().remove("phone_proof_algorithm");
            },
            |c| {
                c.as_object_mut().unwrap().remove("phone_proof_algorithm");
                c["appearance"]["verification"]["algorithms"] =
                    serde_json::json!(["ml_dsa_65_p256", "ed25519"]);
            },
            |c| {
                c["phone_proof_algorithm"] = "ed25519".into();
                c["appearance"]["verification"]["algorithms"][0] = "ed25519".into();
            },
            |c| {
                c["appearance"]["verification"]["algorithms"][1] = "ml_dsa_65_ed25519".into();
            },
        ] {
            refused(&resign(edit, approval_header()));
        }
    }

    #[test]
    fn the_fixture_intent_digest_is_the_canonical_digest() {
        let fixture = fixture();
        let intent: BaseMergeIntentV2 = serde_json::from_value(fixture["intent"].clone()).unwrap();
        let digest = cairn_common::approvals::ApprovalIntent::BaseMergeV2(intent)
            .digest_sha256()
            .unwrap();
        assert_eq!(digest_hex(&digest), fixture["intentDigestSha256"]);
    }

    #[test]
    fn every_mismatch_is_rejected_under_its_journal_state() {
        let fixture = fixture();
        let digest = digest();
        let now = verify_at(&fixture);
        let expect = expectation(&fixture, &digest);
        let check = |token: &str, state: ApprovalOutcome| {
            let rejection = verify_service_assertion(token, &keys(), &expect, now).unwrap_err();
            assert_eq!(rejection.journal_state(), state, "{rejection:?}");
        };
        verify_service_assertion(&resign(|_| {}, approval_header()), &keys(), &expect, now)
            .unwrap();
        verify_service_assertion(
            fixture["assertion"]["jwt"].as_str().unwrap(),
            &keys(),
            &expect,
            now + 86_400,
        )
        .unwrap();

        let jwt = fixture["assertion"]["jwt"].as_str().unwrap();
        let mut forged = jwt.to_string();
        let last = forged.pop().unwrap();
        forged.push(if last == 'A' { 'B' } else { 'A' });
        check(&forged, ApprovalOutcome::InvalidSignature);
        check(
            &resign(|_| {}, Header::new(Algorithm::EdDSA)),
            ApprovalOutcome::InvalidSignature,
        );
        let hs = encode(
            &Header {
                typ: Some(ASSERTION_TYP.to_string()),
                ..Header::new(Algorithm::HS256)
            },
            &serde_json::json!({}),
            &EncodingKey::from_secret(b"secret"),
        )
        .unwrap();
        check(&hs, ApprovalOutcome::InvalidSignature);
        let claims_rejected = |token: String| {
            let rejection = verify_service_assertion(&token, &keys(), &expect, now).unwrap_err();
            assert_eq!(
                rejection.journal_state(),
                ApprovalOutcome::Failed,
                "{rejection:?}"
            );
            let AssertionRejection::ClaimsRejected(detail) = &rejection else {
                panic!("expected a claims rejection, got {rejection:?}");
            };
            assert!(detail.len() <= CLAIMS_DETAIL_MAX_BYTES, "{detail}");
        };
        claims_rejected(resign(
            |claims| {
                claims["appearance"]["verification"]["credential_ref"] = "ab".repeat(32).into()
            },
            approval_header(),
        ));
        claims_rejected(resign(
            |claims| claims["surprise"] = true.into(),
            approval_header(),
        ));
        claims_rejected(resign(
            |claims| claims["exp"] = (now + 300).into(),
            approval_header(),
        ));
        check(
            &resign(
                |claims| claims["iat"] = (now + 61).into(),
                approval_header(),
            ),
            ApprovalOutcome::InvalidSignature,
        );
        check(
            &resign(
                |claims| claims["aud"] = "cairn-runner:other".into(),
                approval_header(),
            ),
            ApprovalOutcome::WrongAudience,
        );
        check(
            &resign(
                |claims| claims["iss"] = "https://evil.test/approvals".into(),
                approval_header(),
            ),
            ApprovalOutcome::WrongAudience,
        );
        check(
            &resign(
                |claims| {
                    claims["principal"]["organization"] = "org-other".into();
                    claims["appearance"]["principal"]["organization"] = "org-other".into();
                },
                approval_header(),
            ),
            ApprovalOutcome::WrongAudience,
        );
        check(
            &resign(
                |claims| claims["intent_digest_sha256"] = "00".repeat(32).into(),
                approval_header(),
            ),
            ApprovalOutcome::InvalidSignature,
        );
        let other = AssertionExpectation {
            enrollment_id: "cae_other",
            ..expect.clone()
        };
        let rejection = verify_service_assertion(jwt, &keys(), &other, now).unwrap_err();
        assert_eq!(rejection.journal_state(), ApprovalOutcome::InvalidSignature);
    }

    #[tokio::test]
    async fn every_recorded_route_response_decodes_into_the_canonical_types() {
        let fixture = fixture();
        let responses = &fixture["responses"];
        let expected = &fixture["assertion"]["expected"];
        let challenge_id = expected["challengeId"].as_str().unwrap();
        let mut http = MockHttpClient::new()
            .respond_to(
                &format!("/approvals/challenges/{challenge_id}/claims"),
                respond(201, &responses["claim"]["claimed"]),
            )
            .respond_to(
                "/completions",
                respond(201, &responses["completion"]["recorded"]),
            )
            .respond_to(
                "/invalidations",
                respond(201, &responses["invalidation"]["stale"]),
            )
            .respond_to(
                "/runner/enrollments/cae_",
                respond(200, &responses["enrollment"]["live"]),
            )
            .respond_to(
                "/runner/enrollments",
                respond(200, &responses["enrollments"]),
            )
            .respond_to(
                "/approvals/challenges/apr_",
                respond(200, &responses["status"]["pending"]),
            )
            .respond_to("/approvals/challenges", respond(201, &responses["issue"]));
        let client = ApprovalsClient::new(&http, Arc::default(), api(), credential());
        let intent: BaseMergeIntentV2 = serde_json::from_value(fixture["intent"].clone()).unwrap();
        let issued = client
            .issue(&intent, &ApprovalAdvisory::default())
            .await
            .unwrap();
        assert_eq!(issued.challenge.intent_digest_sha256, digest());
        assert!(issued.records_proof_algorithms);
        assert_eq!(
            issued.assertion_issuer,
            fixture["assertion"]["expected"]["issuer"]
        );
        let id = issued.challenge.challenge_id.clone();
        assert_eq!(
            client.status(&id).await.unwrap().state,
            ApprovalOutcome::Pending
        );
        assert_eq!(
            client.claim(&id, "aa", "claim-1").await.unwrap(),
            ClaimOutcome::Claimed
        );
        assert_eq!(
            client
                .complete(
                    &id,
                    "aa",
                    "c",
                    "r",
                    CompletionOutcome::Succeeded,
                    serde_json::json!({})
                )
                .await
                .unwrap(),
            ReportOutcome::Recorded
        );
        assert_eq!(
            client.invalidate(&id, "aa", "bb").await.unwrap(),
            InvalidationOutcome::Stale
        );
        assert_eq!(
            client
                .enrollment(expected["enrollmentId"].as_str().unwrap())
                .await
                .unwrap()
                .unwrap()
                .state,
            EnrollmentState::Live
        );
        assert_eq!(client.enrollments().await.unwrap().len(), 1);

        for (_, body) in responses["status"].as_object().unwrap() {
            serde_json::from_value::<StatusDto>(body.clone()).unwrap();
        }
        for (_, body) in responses["enrollment"].as_object().unwrap() {
            serde_json::from_value::<EnrollmentStanding>(body.clone()).unwrap();
        }
        serde_json::from_value::<ClaimDto>(responses["claim"]["alreadyClaimed"].clone()).unwrap();
        serde_json::from_value::<ReportDto>(responses["completion"]["alreadyRecorded"].clone())
            .unwrap();
        serde_json::from_value::<InvalidationDto>(
            responses["invalidation"]["alreadyStale"].clone(),
        )
        .unwrap();

        let bearer = format!("Bearer {}", credential().token());
        assert!(http
            .requests()
            .iter()
            .all(|request| request.authorization() == Some(bearer.as_str())));

        let mut extra = responses["status"]["pending"].clone();
        extra["surprise"] = true.into();
        http = MockHttpClient::new().respond_to("/approvals/challenges/", respond(200, &extra));
        let client = ApprovalsClient::new(&http, Arc::default(), api(), credential());
        assert!(matches!(
            client.status(&id).await,
            Err(ApprovalsError::Unreachable(_))
        ));
    }

    #[tokio::test]
    async fn refusals_are_told_apart_from_not_knowing() {
        let fixture = fixture();
        let responses = &fixture["responses"];
        let http = MockHttpClient::new()
            .respond_to("/claims", respond(409, &responses["claim"]["unavailable"]))
            .respond_to("/completions", HttpResponse::new(503, Vec::new()))
            .respond_to("/challenges", respond(409, &responses["issueRefused"]));
        let client = ApprovalsClient::new(&http, Arc::default(), api(), credential());
        assert_eq!(
            client.claim("apr_1", "aa", "c").await.unwrap(),
            ClaimOutcome::Unavailable
        );
        assert!(matches!(
            client
                .complete(
                    "apr_1",
                    "aa",
                    "c",
                    "r",
                    CompletionOutcome::Failed,
                    serde_json::json!({})
                )
                .await,
            Err(ApprovalsError::Unreachable(_))
        ));
        let intent: BaseMergeIntentV2 = serde_json::from_value(fixture["intent"].clone()).unwrap();
        assert_eq!(
            client.issue(&intent, &ApprovalAdvisory::default()).await,
            Err(ApprovalsError::Refused {
                status: 409,
                message: "no_live_enrollment".to_string()
            })
        );
        assert!(client.status("../tokens").await.is_err());
    }
}
