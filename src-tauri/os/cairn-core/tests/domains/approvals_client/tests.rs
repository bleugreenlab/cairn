use cairn_common::approvals::{ApprovalOutcome, BaseMergeIntentV2, ServiceApprovalAssertion};
use cairn_common::identity::ProofAlgorithm;
use cairn_common::pq::jws::KeySet;
use cairn_common::pq::sig::{SigAlg, SigningKey};
use cairn_core::approvals_client::*;
use cairn_core_base::api::{ApiConfig, RunnerCredential};
use cairn_core_base::services::testing::MockHttpClient;
use cairn_core_base::services::HttpResponse;
use std::sync::Arc;

const FIXTURE: &str = include_str!("../../../../../../fixtures/approvals/runner-routes-v2.json");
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

fn keys() -> KeySet {
    KeySet::network_approval_jwks(fixture()["assertion"]["jwks"].to_string().as_bytes()).unwrap()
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

fn resign(edit: impl FnOnce(&mut serde_json::Value), header: serde_json::Value) -> String {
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
    let key = SigningKey::from_seed(SigAlg::Ed25519, &hex_bytes(SEED)).unwrap();
    let header = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&header).unwrap());
    let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(serde_json::to_vec(&claims).unwrap());
    let input = format!("{header}.{payload}");
    let signature = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(key.sign(input.as_bytes()).unwrap());
    format!("{input}.{signature}")
}

fn hex_bytes(value: &str) -> Vec<u8> {
    (0..value.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&value[i..i + 2], 16).unwrap())
        .collect()
}

fn approval_header() -> serde_json::Value {
    serde_json::json!({"alg": "EdDSA", "typ": ASSERTION_TYP})
}

#[tokio::test]
async fn network_jwks_keeps_legacy_and_purpose_bound_approvals_working() {
    let fixture = fixture();
    let mut mixed = fixture["assertion"]["jwks"].clone();
    mixed["keys"].as_array_mut().unwrap().insert(
        0,
        serde_json::json!({"kty": "EC", "crv": "P-256", "kid": "unrelated"}),
    );
    let api = api();
    let http = MockHttpClient::new().respond_to(&api.jwks_url(), respond(200, &mixed));
    let client = ApprovalsClient::new(&http, Arc::default(), api, credential());
    let digest = digest();
    let expected = expectation(&fixture, &digest);
    let now = verify_at(&fixture);
    for sample in ["legacyJwt", "jwt"] {
        client
            .verify_assertion(
                fixture["assertion"][sample].as_str().unwrap(),
                &expected,
                now,
            )
            .await
            .unwrap();
    }
    assert_eq!(http.requests().len(), 1);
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
    verify_service_assertion(&resign(|_| {}, approval_header()), &keys(), &expect, now).unwrap();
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
        &resign(|_| {}, serde_json::json!({"alg": "EdDSA", "typ": "JWT"})),
        ApprovalOutcome::InvalidSignature,
    );
    let unsupported = resign(
        |_| {},
        serde_json::json!({"alg": "ML-DSA-65-Ed25519", "typ": ASSERTION_TYP}),
    );
    check(&unsupported, ApprovalOutcome::InvalidSignature);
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
        |claims| claims["appearance"]["verification"]["credential_ref"] = "ab".repeat(32).into(),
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
    serde_json::from_value::<InvalidationDto>(responses["invalidation"]["alreadyStale"].clone())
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
