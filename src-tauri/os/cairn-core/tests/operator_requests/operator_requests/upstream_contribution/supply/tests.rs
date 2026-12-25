use cairn_common::identity::{
    Address, AppearanceEvidence, CredentialRef, DelegationHop, VerificationMethod,
    VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::identity::{AppearanceSnapshot, AppearanceTransport, PrincipalRef};
use cairn_core::operator_requests::upstream_contribution::supply::*;

fn machine() -> PrincipalRef {
    PrincipalRef::Machine {
        device_id: "test-device".into(),
    }
}

fn evidence(transport: AppearanceTransport, verified: bool) -> AppearanceEvidence {
    let verification = if verified {
        VerificationRecord::new(
            VerificationMethod::DeviceOwnerAuthentication,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("device_owner_authentication").unwrap(),
            1,
            Vec::new(),
        )
    } else {
        VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::None,
            None,
            None,
            None,
            None,
            VerificationStrength::new("none").unwrap(),
            1,
            Vec::new(),
        )
    }
    .unwrap();
    AppearanceEvidence::new(
        transport,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        verification,
        1,
        None,
    )
    .unwrap()
}

fn appearing(principal: &PrincipalRef, evidence: AppearanceEvidence) -> AppearanceSnapshot {
    AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap()
}

#[test]
fn only_the_verified_undelegated_desktop_operator_supplies_fields() {
    let desktop = evidence(AppearanceTransport::AuthenticatedDesktop, true);
    assert!(refuse_supplier(&machine(), &appearing(&machine(), desktop.clone())).is_ok());

    let human = PrincipalRef::Human {
        issuer: "https://cairn.computer".into(),
        subject: "owner".into(),
        organization: Some("org".into()),
    };
    let external = PrincipalRef::External {
        provider: "github".into(),
        namespace: "user".into(),
        id: "42".into(),
    };
    let delegated = AppearanceSnapshot::new(
        machine(),
        desktop.clone(),
        vec![DelegationHop {
            acting: machine(),
            represented: human.clone(),
            evidence: desktop.clone(),
            asserted_by: machine(),
            asserted_at: 1,
        }],
        Some(human.clone()),
    )
    .unwrap();
    let refused = [
        (
            "an external principal",
            external.clone(),
            appearing(&external, desktop.clone()),
        ),
        ("a delegated appearance", machine(), delegated),
        (
            "an unverified machine",
            machine(),
            appearing(
                &machine(),
                evidence(AppearanceTransport::AuthenticatedDesktop, false),
            ),
        ),
        (
            "a runner session's machine",
            machine(),
            appearing(&machine(), evidence(AppearanceTransport::LocalInvoke, true)),
        ),
        (
            "a signed-in owner over the operator API",
            human.clone(),
            appearing(
                &human,
                evidence(AppearanceTransport::AuthenticatedOperator, true),
            ),
        ),
        (
            "a remote intent",
            human.clone(),
            appearing(&human, evidence(AppearanceTransport::RemoteIntent, true)),
        ),
    ];
    for (case, principal, appearance) in refused {
        let why = refuse_supplier(&principal, &appearance).unwrap_err();
        assert!(
            why.contains("card") || why.contains("operator attribution"),
            "{case}: {why}"
        );
    }
}
