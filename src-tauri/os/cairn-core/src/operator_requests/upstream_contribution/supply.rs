use cairn_common::identity::{AppearanceSnapshot, AppearanceTransport, PrincipalRef};
use cairn_common::requests::{
    ActorFacts, ContributionAct, OperatorRequest, RequestKind, RequestState, StackChoice,
};
use cairn_db::storage::upstream_contribution_open::SuppliedField;
use serde::Deserialize;

use crate::orchestrator::Orchestrator;
use crate::security::Sanitizer;

pub const CARD_ONLY: &str = "operator-written fields are set only on the card in the desktop app";

pub const STACK_CARD_ONLY: &str =
    "whether a cut stacks on another contribution is chosen only on the card in the desktop app";

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct FieldInput {
    pub name: String,
    pub text: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SupplyInput {
    pub request_id: String,
    pub revision: i64,
    pub facts_version: i64,
    #[serde(default)]
    pub fields: Vec<FieldInput>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct StackingInput {
    pub request_id: String,
    pub revision: i64,
    pub facts_version: i64,
    pub choice: StackChoice,
}

fn refuse_supplier(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<(), String> {
    refuse_operator(principal, appearance, CARD_ONLY)
}

fn refuse_operator(
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
    card_only: &str,
) -> Result<(), String> {
    crate::operator_requests::validate_operator(principal, appearance)?;
    let desktop = appearance.evidence().transport == AppearanceTransport::AuthenticatedDesktop;
    let verified = appearance.evidence().verification.status()
        == cairn_common::identity::VerificationStatus::Verified;
    let operator = matches!(
        principal,
        PrincipalRef::Human { .. } | PrincipalRef::Machine { .. }
    );
    if !operator || !desktop || !verified || !appearance.delegation().is_empty() {
        return Err(format!("{card_only}; nothing was saved"));
    }
    Ok(())
}

pub async fn choose_stacking(
    orch: &Orchestrator,
    input: StackingInput,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    refuse_operator(principal, appearance, STACK_CARD_ONLY)?;
    let request = cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {} does not exist", input.request_id))?;
    const UNSTACKABLE: &str =
        "only an open card whose cut depends on another open contribution takes a choice to \
         stack; nothing was saved";
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Err(UNSTACKABLE.into());
    }
    let filing = crate::models::contribution_filing::decode(request.target.as_deref())?;
    if filing.act != ContributionAct::Open {
        return Err(UNSTACKABLE.into());
    }
    if request.revision != input.revision
        || request.facts.as_ref().map(|facts| facts.version) != Some(input.facts_version)
    {
        return Err(
            "This card changed since it was shown; nothing was saved. Review it and choose again"
                .into(),
        );
    }
    let offered = request
        .facts
        .as_ref()
        .and_then(|facts| serde_json::from_value::<ActorFacts>(facts.document.clone()).ok())
        .and_then(|facts| facts.upstream_contribution_open)
        .and_then(|open| open.stack)
        .is_some_and(|stack| stack.offers_choice());
    if !offered {
        return Err(UNSTACKABLE.into());
    }
    cairn_db::storage::requests::choose_contribution_stacking(
        &orch.db.local,
        &cairn_db::storage::requests::ContributionStackChoice {
            request_id: input.request_id.clone(),
            execution_id: filing.execution_id.clone(),
            revision: input.revision,
            facts_version: input.facts_version,
            operator: principal.clone(),
            appearance: appearance.clone(),
            choice: input.choice,
            now: chrono::Utc::now().timestamp(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    super::super::delivery::kick();
    super::super::refresh_facts(orch, &input.request_id).await?;
    cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the request disappeared".to_string())
}

fn human_fields(
    policy: cairn_config::project_settings::ContributionSettings,
) -> Vec<(String, bool)> {
    policy
        .human_fields
        .into_iter()
        .map(|field| (field.name, field.required))
        .collect()
}

pub async fn supply_fields(
    orch: &Orchestrator,
    input: SupplyInput,
    principal: &PrincipalRef,
    appearance: &AppearanceSnapshot,
) -> Result<OperatorRequest, String> {
    refuse_supplier(principal, appearance)?;
    let request = cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {} does not exist", input.request_id))?;
    const UNWRITABLE: &str = "only a card that opens a pull request, edits its body or replies \
         on it takes operator-written fields";
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Err(UNWRITABLE.into());
    }
    let filing = crate::models::contribution_filing::decode(request.target.as_deref())?;
    if request.revision != input.revision
        || request.facts.as_ref().map(|facts| facts.version) != Some(input.facts_version)
    {
        return Err(
            "This card changed since it was shown; nothing was saved. Review it and save again"
                .into(),
        );
    }
    let declared: Vec<(String, bool)> = match filing.act {
        ContributionAct::Open => {
            let (repo, db) = super::open::project_repo(orch, &filing).await?;
            human_fields(
                super::open::settings(orch, &db, &filing, &repo)
                    .await?
                    .unwrap_or_default(),
            )
        }
        ContributionAct::Update => {
            let edits_body = request
                .facts
                .as_ref()
                .and_then(|facts| facts.document.pointer("/upstreamContribution/body"))
                .is_some();
            if !edits_body {
                return Err(format!("{UNWRITABLE}; this update does not edit the body"));
            }
            let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
                .await
                .map_err(|error| error.to_string())?;
            let store = super::store_for(orch, &db, &filing.project_id).await?;
            human_fields(
                super::open::policy(orch, &db, &filing.project_id, &store)
                    .await?
                    .unwrap_or_default(),
            )
        }
        ContributionAct::Comment => vec![(super::comment::REPLY_FIELD.to_string(), false)],
        ContributionAct::Adopt => return Err(UNWRITABLE.into()),
    };
    let mut fields = Vec::with_capacity(input.fields.len());
    for field in input.fields {
        let (_, required) = declared
            .iter()
            .find(|(name, _)| *name == field.name)
            .ok_or_else(|| {
                format!(
                    "`{}` is not a field this card takes; nothing was saved",
                    field.name
                )
            })?;
        let mut scrubbed = field.text.clone();
        Sanitizer::exact().text_in_place(&mut scrubbed);
        if scrubbed != field.text {
            return Err(format!(
                "`{}` holds text that looks like a secret, which a pull request must never carry; \
                 nothing was saved",
                field.name
            ));
        }
        if field.text.trim().is_empty() && *required {
            return Err(format!(
                "`{}` is required and cannot be emptied; nothing was saved",
                field.name
            ));
        }
        fields.push(SuppliedField {
            sha256: crate::upstream_contributions::render::sha256_hex(&field.text),
            name: field.name,
            text: field.text,
        });
    }
    if fields.is_empty() {
        return Err("no field was named; nothing was saved".into());
    }
    cairn_db::storage::requests::supply_contribution_fields(
        &orch.db.local,
        &cairn_db::storage::requests::ContributionFieldSupply {
            request_id: input.request_id.clone(),
            revision: input.revision,
            facts_version: input.facts_version,
            operator: principal.clone(),
            appearance: appearance.clone(),
            fields,
            now: chrono::Utc::now().timestamp(),
        },
    )
    .await
    .map_err(|error| error.to_string())?;
    super::super::delivery::kick();
    super::super::refresh_facts(orch, &input.request_id).await?;
    cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the request disappeared".to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::identity::{
        Address, AppearanceEvidence, CredentialRef, DelegationHop, VerificationMethod,
        VerificationRecord, VerificationStatus, VerificationStrength,
        DEVICE_OWNER_AUTHENTICATION_ISSUER,
    };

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
}
