use cairn_common::identity::{AppearanceSnapshot, PrincipalRef};
use cairn_common::requests::materiality::{
    self, compare, needs_reask, summary, Class, Current, Shown,
};
use cairn_common::requests::*;
use cairn_db::storage::requests::KeyProofSettlement;
use cairn_db::storage::security_key_ceremonies::{
    self as ceremonies, Burn, CeremonyContext, CeremonyId, CeremonyPurpose, RequestCeremony,
};
use cairn_db::storage::security_keys::SecurityKeyScope;
use serde::Serialize;

use super::{
    accept_with, changed, consumer, name_requesters, publish, reask, require_request, store,
    uncovered_commits, ActorFacts, FACTS_REPLACED,
};
use crate::orchestrator::Orchestrator;
use crate::security::security_key_acts::{self as acts, IssuedChallenge, PresentedProof, Signer};

#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum RequestKeyChallenge {
    Issued(IssuedChallenge),
    Changed(Box<AcceptOutcome>),
}

fn scope(orch: &Orchestrator) -> Result<SecurityKeyScope, String> {
    crate::security::local_verification::operator_scope(orch)
}

pub(super) fn presenting_operator(
    principal: &PrincipalRef,
    template: &AppearanceSnapshot,
) -> Result<acts::Presenter, String> {
    template.validate().map_err(|error| error.to_string())?;
    if template.principal() != principal {
        return Err("Operator request decisions require proven operator attribution".into());
    }
    acts::presenter(template)
}

fn now_ms() -> i64 {
    chrono::Utc::now().timestamp_millis()
}

pub async fn prepare_request_key_verification(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    template: &AppearanceSnapshot,
    signer: Signer,
) -> Result<RequestKeyChallenge, String> {
    let presenter = presenting_operator(principal, template)?;
    let scope = scope(orch)?;
    let request = require_request(orch, id).await?;
    if request.kind == RequestKind::SettingsChange
        && super::settings_change::draft(request.target.as_deref())?.section
            == cairn_uri::SettingsSection::Accounts
    {
        return Err("Accounts drafts require dedicated desktop confirmation".into());
    }
    if request.kind == RequestKind::SecretSlot {
        return Err(
            "A secret_slot card is answered by storing the secret on the card, not by accepting it"
                .into(),
        );
    }
    if request.state != RequestState::Open {
        return Err("Only an open operator request can be accepted".into());
    }
    let adapter = consumer(orch, request.kind).await?;
    let shown_row = store::get_facts_version(&orch.db.local, &request.id, facts_version)
        .await
        .map_err(|error| error.to_string())?
        .filter(|row| row.schema_version == 1);
    let Some((shown_row, shown)) = shown_row.and_then(|row| {
        serde_json::from_value::<ActorFacts>(row.document.clone())
            .ok()
            .map(|facts| (row, facts))
    }) else {
        return changed(orch, &request, vec![], FACTS_REPLACED.into())
            .await
            .map(|changed| RequestKeyChallenge::Changed(Box::new(changed)));
    };
    let now_facts = publish(orch, &request, adapter.as_ref())
        .await
        .map_err(|error| format!("Actor facts are unavailable: {error}"))?;
    let uncovered = uncovered_commits(orch, &request, &now_facts.facts, adapter.as_ref()).await;
    let current = Current {
        facts: &now_facts.facts,
        unavailable: now_facts.unavailable.as_deref(),
        revision: request.revision,
        uncovered_commits: &uncovered,
    };
    let mut changes = compare(
        request.kind,
        &Shown {
            facts: &shown,
            unavailable: shown_row.unavailable.as_deref(),
            revision,
        },
        &current,
    );
    name_requesters(&mut changes, &request);
    if changes.iter().any(|change| change.class == Class::Frozen) {
        return Err("The displayed act differs from the request's frozen act".into());
    }
    if let Some(why) = &now_facts.unavailable {
        if shown_row.unavailable.is_some() {
            return Err(why.clone());
        }
        let line = summary(&changes);
        return changed(orch, &request, changes, line)
            .await
            .map(|changed| RequestKeyChallenge::Changed(Box::new(changed)));
    }
    let ceremony = CeremonyId::mint();
    let uncovered_shown = uncovered_commits(orch, &request, &shown, adapter.as_ref()).await;
    let signed = materiality::project(
        request.kind,
        &Current {
            facts: &shown,
            unavailable: shown_row.unavailable.as_deref(),
            revision,
            uncovered_commits: &uncovered_shown,
        },
        ceremony.as_str(),
    )
    .map_err(|error| error.to_string())?;
    let carries = materiality::project(request.kind, &current, ceremony.as_str())
        .map_err(|error| error.to_string())?
        .digest()
        == signed.digest();
    if needs_reask(&changes) || !carries {
        return reask(orch, &request, &now_facts, changes)
            .await
            .map(|changed| RequestKeyChallenge::Changed(Box::new(changed)));
    }
    let context = CeremonyContext::OperatorRequest(RequestCeremony {
        workspace_id: request.workspace_id.clone(),
        cohort_id: request.cohort_id.clone(),
        request_id: request.id.clone(),
        kind: request.kind,
        target_identity: request.target_identity.clone(),
        revision,
        facts_version,
        coverage: *signed
            .signed()
            .map_err(|error| error.to_string())?
            .coverage(),
    });
    let remote = match presenter {
        acts::Presenter::Desktop => None,
        remote => remote.bind(&super::approval_text::request(request.kind, &shown)?)?,
    };
    acts::issue(
        &orch.db.local,
        &scope,
        signer,
        ceremony,
        context,
        signed.digest(),
        remote,
    )
    .await
    .map(RequestKeyChallenge::Issued)
}

pub async fn accept_request_key_verification(
    orch: &Orchestrator,
    id: &str,
    revision: i64,
    facts_version: i64,
    principal: &PrincipalRef,
    template: &AppearanceSnapshot,
    presented: &PresentedProof,
) -> Result<AcceptOutcome, String> {
    presenting_operator(principal, template)?;
    let scope = scope(orch)?;
    let db = &orch.db.local;
    let ceremony_id =
        CeremonyId::parse(presented.ceremony_id()).ok_or("That is not a key-approval ceremony")?;
    let issued = ceremonies::get(db, &scope, &ceremony_id)
        .await
        .map_err(|error| error.to_string())?
        .map(|ceremony| ceremony.context);
    let Some(CeremonyContext::OperatorRequest(issued)) = issued else {
        return Err(
            "No security-key approval for an operator request was issued on this Mac".into(),
        );
    };
    if issued.request_id != id
        || issued.revision != revision
        || issued.facts_version != facts_version
    {
        acts::abandon(db, &scope, &ceremony_id).await;
        return Err(
            "This security-key approval was issued for another card; nothing was accepted".into(),
        );
    }
    let verified = acts::verify_issued(
        db,
        &scope,
        presented,
        CeremonyPurpose::OperatorRequest,
        template,
    )
    .await
    .map_err(String::from)?;
    let settlement = KeyProofSettlement {
        scope: scope.clone(),
        proof: verified.proof,
    };
    let outcome = accept_with(
        orch,
        id,
        issued.revision,
        issued.facts_version,
        &verified.principal,
        &verified.appearance,
        Some(&settlement),
    )
    .await;
    match &outcome {
        Ok(AcceptOutcome::Accepted { .. }) => {}
        Ok(AcceptOutcome::Changed { .. }) => {
            if let Err(error) =
                ceremonies::burn(db, &scope, &ceremony_id, Burn::Changed, now_ms()).await
            {
                log::warn!("a changed security-key ceremony could not be ended: {error}");
            }
        }
        Err(_) => acts::abandon(db, &scope, &ceremony_id).await,
    }
    outcome
}
