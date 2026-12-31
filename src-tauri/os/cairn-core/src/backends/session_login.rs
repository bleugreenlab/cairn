use crate::credentials::{ApiProvider, CredentialAccess, LoginError, ProviderAuth};
use crate::orchestrator::Orchestrator;
use cairn_common::security::BrokeredSecret;

#[derive(Debug, Clone, Copy)]
pub struct SessionLogin<'a> {
    pub access: CredentialAccess,
    pub account_id: Option<&'a str>,
}

#[derive(Debug)]
pub struct LoginRefusal {
    pub account_id: Option<String>,
    pub error: LoginError,
}

impl LoginRefusal {
    pub(super) fn on(account_id: &str) -> impl FnOnce(LoginError) -> Self + '_ {
        move |error| Self {
            account_id: Some(account_id.to_string()),
            error,
        }
    }
}

impl From<LoginError> for LoginRefusal {
    fn from(error: LoginError) -> Self {
        Self {
            account_id: None,
            error,
        }
    }
}

pub(super) fn account_removed(provider: &str) -> LoginError {
    format!("The {provider} account this session was waiting for is no longer configured").into()
}

pub(super) fn session_api_key(
    orch: &Orchestrator,
    provider: ApiProvider,
    (backend_key, backend_name): (&str, &str),
    login: SessionLogin<'_>,
) -> Result<Option<BrokeredSecret>, LoginRefusal> {
    let metadata = orch.provider_metadata().map_err(LoginError::Unavailable)?;
    let account = metadata.as_ref().and_then(|metadata| {
        metadata.best_account_for(provider, backend_key, login.account_id, None)
    });
    let Some(account) = account else {
        return match login.account_id {
            Some(_) => Err(account_removed(backend_name).into()),
            None => Ok(None),
        };
    };
    let ProviderAuth::ApiKey { value } = &account.auth else {
        return Ok(None);
    };
    orch.resolve_provider_api_key_with_access(
        provider,
        value,
        &format!("{backend_name} request"),
        login.access,
    )
    .map(Some)
    .map_err(LoginRefusal::on(&account.id))
}

pub(crate) fn refused_login(orch: &Orchestrator, run_id: &str, refusal: LoginRefusal) -> String {
    if matches!(refusal.error, LoginError::Unavailable(_)) {
        match refusal.account_id.as_deref() {
            Some(account_id) => orch
                .start_attempts
                .login_was_unavailable_for(run_id, account_id),
            None => orch.start_attempts.login_was_unavailable(run_id),
        }
    }
    refusal.error.into()
}

#[cfg(test)]
mod tests;
