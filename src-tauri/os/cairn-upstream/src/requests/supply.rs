use cairn_common::identity::{AppearanceSnapshot, AppearanceTransport, PrincipalRef};
use cairn_common::requests::{
    ActorFacts, ContributionAct, OperatorRequest, RequestKind, RequestState, StackChoice,
};
use cairn_db::storage::upstream_contribution_open::SuppliedField;
use serde::Deserialize;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::operator_requests::upstream_contribution::FieldInput;
use cairn_core::security::Sanitizer;

pub const CARD_ONLY: &str = "operator-written fields are set only on the card in the desktop app";

pub const STACK_CARD_ONLY: &str =
    "whether a cut stacks on another contribution is chosen only on the card in the desktop app";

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

#[doc(hidden)]
pub fn refuse_supplier(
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
    cairn_core::operator_requests::validate_operator(principal, appearance)?;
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
    let remote = cairn_db::storage::requests::is_remote_card_operator(principal, appearance);
    if !remote {
        refuse_operator(principal, appearance, STACK_CARD_ONLY)?;
    }
    let request = cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {} does not exist", input.request_id))?;
    if remote && !appearance.acts_as_desktop() {
        cairn_core::operator_requests::remote::require_owned(orch, &request).await?;
    }
    const UNSTACKABLE: &str =
        "only an open card whose cut depends on another open contribution takes a choice to \
         stack; nothing was saved";
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Err(UNSTACKABLE.into());
    }
    let filing = cairn_core::models::contribution_filing::decode(request.target.as_deref())?;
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
    cairn_core::operator_requests::delivery::kick();
    if !remote {
        cairn_core::operator_requests::refresh_facts(orch, &input.request_id).await?;
    }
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
    let remote = cairn_db::storage::requests::is_remote_card_operator(principal, appearance);
    if !remote {
        refuse_supplier(principal, appearance)?;
    }
    let request = cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("request {} does not exist", input.request_id))?;
    if remote && !appearance.acts_as_desktop() {
        cairn_core::operator_requests::remote::require_owned(orch, &request).await?;
    }
    const UNWRITABLE: &str = "only a card that opens a pull request, edits its body or replies \
         on it takes operator-written fields";
    if request.kind != RequestKind::UpstreamContribution || request.state != RequestState::Open {
        return Err(UNWRITABLE.into());
    }
    let filing = cairn_core::models::contribution_filing::decode(request.target.as_deref())?;
    if request.revision != input.revision
        || request.facts.as_ref().map(|facts| facts.version) != Some(input.facts_version)
    {
        return Err(
            "This card changed since it was shown; nothing was saved. Review it and save again"
                .into(),
        );
    }
    let declared = if remote {
        cairn_core::operator_requests::remote::refuse_redacted_fields(
            orch,
            &request,
            &input.fields,
        )
        .await?;
        cairn_core::operator_requests::remote::displayed_fields(&request)
    } else {
        match filing.act {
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
                    .and_then(|facts| {
                        serde_json::from_value::<ActorFacts>(facts.document.clone()).ok()
                    })
                    .and_then(|facts| facts.upstream_contribution)
                    .is_some_and(|act| act.body.is_some());
                if !edits_body {
                    return Err(format!("{UNWRITABLE}; this update does not edit the body"));
                }
                let db =
                    cairn_core_base::routing::owning_db_for_project(&orch.db, &filing.project_id)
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
        }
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
            sha256: crate::render::sha256_hex(&field.text),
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
    cairn_core::operator_requests::delivery::kick();
    if !remote {
        cairn_core::operator_requests::refresh_facts(orch, &input.request_id).await?;
    }
    cairn_db::storage::requests::get_request(&orch.db.local, &input.request_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| "the request disappeared".to_string())
}
