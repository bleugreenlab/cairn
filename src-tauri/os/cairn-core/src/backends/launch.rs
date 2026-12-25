// WHY: Installed-provider policy is enforced by the callers. This gate checks the named provider's verb without filtering against the installed catalog.

use cairn_models::interface::retention::Requirements;
use cairn_models::interface::{NoOffer, SelectedOffer};
use cairn_models::types::catalog::VerbKind;

use super::retention::ZdrAdmission;
use super::{AgentBackend, CompletionFailure, CompletionOutcome, CompletionRequest, SessionConfig};
use crate::orchestrator::Orchestrator;

pub struct Admitted {
    _sealed: (),
    zero_data_retention: Option<ZdrAdmission>,
}

impl Admitted {
    pub(crate) fn zero_data_retention(&self) -> Option<&ZdrAdmission> {
        self.zero_data_retention.as_ref()
    }

    #[cfg(any(test, feature = "test-utils"))]
    #[doc(hidden)]
    pub fn for_test(zero_data_retention: Option<ZdrAdmission>) -> Self {
        Self {
            _sealed: (),
            zero_data_retention,
        }
    }
}

#[derive(Debug)]
#[doc(hidden)]
pub enum LaunchError {
    Unserved(NoOffer),
    Retention(String),
    Completion(CompletionFailure),
}

#[doc(hidden)]
pub fn start_session(
    orch: &Orchestrator,
    provider: &str,
    backend: &dyn AgentBackend,
    config: SessionConfig,
) -> Result<(), String> {
    let project_id = Some(config.project_id.as_str()).filter(|id| !id.is_empty());
    let model = config.model.as_ref().map(|model| model.as_str());
    let mut admitted = admit(orch, provider, model, VerbKind::Session, project_id)
        .map_err(|refusal| refusal.to_string())?;
    admitted.zero_data_retention = super::retention::admit(
        orch,
        provider,
        backend,
        model.unwrap_or_default(),
        &Requirements::default(),
        project_id,
        VerbKind::Session,
    )?;
    backend.start_session(config, orch, admitted)
}

#[doc(hidden)]
pub fn complete(
    orch: &Orchestrator,
    provider: &str,
    backend: &dyn AgentBackend,
    request: CompletionRequest,
) -> Result<CompletionOutcome, LaunchError> {
    let mut admitted = admit(
        orch,
        provider,
        Some(request.model.as_str()),
        VerbKind::Complete,
        request.project_id.as_deref(),
    )
    .map_err(LaunchError::Unserved)?;
    admitted.zero_data_retention = super::retention::admit(
        orch,
        provider,
        backend,
        &request.model,
        &request.requirements,
        request.project_id.as_deref(),
        VerbKind::Complete,
    )
    .map_err(LaunchError::Retention)?;
    backend
        .complete(request, orch, admitted)
        .map_err(LaunchError::Completion)
}

#[doc(hidden)]
pub fn admit_route(
    orch: &Orchestrator,
    offer: &SelectedOffer,
    requirements: &Requirements,
    project_id: Option<&str>,
    verb: VerbKind,
) -> Result<Admitted, String> {
    orch.quiesce.refuse()?;
    let backend = super::backend_for_name(Some(&offer.provider));
    Ok(Admitted {
        _sealed: (),
        zero_data_retention: super::retention::admit(
            orch,
            &offer.provider,
            backend.as_ref(),
            &offer.model,
            requirements,
            project_id,
            verb,
        )?,
    })
}

#[doc(hidden)]
pub fn admit_probe(orch: &Orchestrator, offer: &SelectedOffer) -> Result<Admitted, String> {
    admit_route(
        orch,
        offer,
        &Requirements::default(),
        None,
        VerbKind::Decide,
    )
}

#[derive(Debug)]
pub(crate) enum RelayLaunchError {
    Unserved(NoOffer),
    Refused(super::relay::RelayRefusal),
}

pub(crate) fn relay_route(
    orch: &Orchestrator,
    provider: &str,
    backend: &dyn AgentBackend,
    request: super::relay::RelayRequest<'_>,
) -> Result<cairn_models::interface::relay::RelayRoute, RelayLaunchError> {
    let admitted = admit(
        orch,
        provider,
        Some(request.model),
        request.door.verb(),
        None,
    )
    .map_err(RelayLaunchError::Unserved)?;
    backend
        .relay_route(orch, request, admitted)
        .map_err(RelayLaunchError::Refused)
}

// WHY: Backend defaults are conversational, so a session without a model does not need a catalog offer.
#[doc(hidden)]
pub fn admit(
    orch: &Orchestrator,
    provider: &str,
    model: Option<&str>,
    verb: VerbKind,
    project_id: Option<&str>,
) -> Result<Admitted, NoOffer> {
    let admitted = Admitted {
        _sealed: (),
        zero_data_retention: None,
    };
    let Some(model) = model.map(str::trim).filter(|model| !model.is_empty()) else {
        return Ok(admitted);
    };
    orch.catalog_provider(provider, project_id)
        .admit(model, verb)?;
    Ok(admitted)
}
