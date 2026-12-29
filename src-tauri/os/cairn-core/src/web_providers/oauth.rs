use std::path::Path;

use cairn_packs::provider::{CredentialDecl, OAuthDecl, OAuthRedirect};

use crate::security::mcp_oauth::login_lease::Relocation;
use crate::security::mcp_oauth::store::{
    self, OAuthStatus, PendingAuthorization, StoredAuth, PENDING_MAX_AGE_SECS,
};
use crate::security::mcp_oauth::{
    build_authorize_url, exchange_code, generate_pkce, generate_state,
};

pub fn account(pack: &str, credential: &str) -> String {
    crate::config::secrets::pack_credential_key(pack, credential)
}

fn pending_account(pack: &str, credential: &str) -> String {
    format!("{}/pending", account(pack, credential))
}

pub fn status(pack: &str, credential: &str) -> OAuthStatus {
    store::status(&account(pack, credential))
}

fn declared(config_dir: &Path, pack: &str, credential: &str) -> Result<OAuthDecl, String> {
    let declared = super::installed_credential(config_dir, pack, credential)?;
    declared
        .oauth()
        .cloned()
        .ok_or_else(|| format!("Credential `{pack}/{credential}` is not an OAuth credential"))
}

pub fn redirect(config_dir: &Path, pack: &str, credential: &str) -> Result<OAuthRedirect, String> {
    Ok(declared(config_dir, pack, credential)?.redirect)
}

pub struct Started {
    pub url: String,
    pub redirect_uri: String,
}

pub fn begin(
    config_dir: &Path,
    pack: &str,
    credential: &str,
    loopback_uri: Option<&str>,
) -> Result<Started, String> {
    let oauth = declared(config_dir, pack, credential)?;
    let redirect_uri = match (&oauth.redirect, loopback_uri) {
        (OAuthRedirect::Relay(_), _) => oauth.redirect.relay_uri().expect("a relay redirect"),
        (OAuthRedirect::Loopback, Some(uri)) => uri.to_string(),
        (OAuthRedirect::Loopback, None) => {
            return Err(format!(
                "Credential `{pack}/{credential}` redirects to a loopback listener"
            ))
        }
    };
    let pkce = generate_pkce();
    let state = generate_state();
    store::save_pending(
        &pending_account(pack, credential),
        &PendingAuthorization {
            state: state.clone(),
            code_verifier: pkce.verifier,
            created_at: chrono::Utc::now().timestamp(),
        },
    )?;
    let url = build_authorize_url(
        &oauth.authorize,
        &oauth.client_id,
        &redirect_uri,
        "",
        &state,
        &pkce.challenge,
        Some(&oauth.scopes.join(" ")),
    )?;
    Ok(Started { url, redirect_uri })
}

pub fn abandon(pack: &str, credential: &str) {
    let _ = store::take_pending(&pending_account(pack, credential));
}

fn granted_scopes(response_scope: Option<&str>, requested: &[String]) -> Vec<String> {
    match response_scope.map(str::trim).filter(|s| !s.is_empty()) {
        Some(scope) => scope.split_whitespace().map(str::to_string).collect(),
        None => requested.to_vec(),
    }
}

fn issuer_of(authorize: &str) -> Option<String> {
    let url = url::Url::parse(authorize).ok()?;
    Some(format!("{}://{}", url.scheme(), url.host_str()?))
}

pub fn abandon_relay(config_dir: &Path, relay: &str) {
    if let Ok((pack, credential)) = resolve_relay(config_dir, relay) {
        abandon(&pack, &credential);
    }
}

pub async fn complete(
    config_dir: &Path,
    pack: &str,
    credential: &str,
    code: &str,
    state: &str,
    redirect_uri: &str,
) -> Result<OAuthStatus, String> {
    let oauth = declared(config_dir, pack, credential)?;
    let account = account(pack, credential);
    let sign_in = store::SignIn::begin(&account).await?;
    let pending = store::take_pending(&pending_account(pack, credential))?.ok_or_else(|| {
        format!("No authorization of `{pack}/{credential}` is pending. Start authorization again.")
    })?;
    if chrono::Utc::now().timestamp() - pending.created_at > PENDING_MAX_AGE_SECS {
        return Err("Authorization expired. Start authorization again.".to_string());
    }
    if pending.state != state {
        return Err("Authorization state mismatch — possible CSRF; aborting".to_string());
    }
    let tokens = exchange_code(
        &oauth.token,
        &oauth.client_id,
        None,
        code,
        &pending.code_verifier,
        redirect_uri,
        "",
    )
    .await?;
    sign_in
        .save(StoredAuth {
            issuer: issuer_of(&oauth.authorize),
            resource: String::new(),
            authorization_endpoint: oauth.authorize.clone(),
            token_endpoint: oauth.token.clone(),
            registration_endpoint: None,
            revocation_endpoint: None,
            client_id: oauth.client_id.clone(),
            client_secret: None,
            access_token: tokens.access_token,
            refresh_token: tokens.refresh_token,
            expires_at: tokens.expires_at,
            scopes: granted_scopes(tokens.scope.as_deref(), &oauth.scopes),
            needs_scopes: Vec::new(),
            rejected_at: None,
        })
        .await?;
    super::choices::settle_after_connect(config_dir, pack, credential).await;
    Ok(store::status(&account))
}

pub async fn complete_relay(
    config_dir: &Path,
    relay: &str,
    code: &str,
    state: &str,
) -> Result<(String, String), String> {
    let (pack, credential) = resolve_relay(config_dir, relay)?;
    let redirect_uri = OAuthRedirect::Relay(relay.to_string())
        .relay_uri()
        .expect("a relay redirect");
    complete(config_dir, &pack, &credential, code, state, &redirect_uri).await?;
    Ok((pack, credential))
}

pub fn sign_out(pack: &str, credential: &str) -> Result<(), String> {
    abandon(pack, credential);
    store::delete(&account(pack, credential))
}

pub fn resolve_relay(config_dir: &Path, relay: &str) -> Result<(String, String), String> {
    let mut holders = cairn_packs::provider::relay_holders(config_dir, relay);
    match holders.len() {
        1 => {
            let (pack, credential) = holders.remove(0);
            Ok((pack, credential.name))
        }
        0 => Err(format!(
            "No installed pack credential claims the OAuth relay `{relay}`"
        )),
        _ => Err(format!(
            "The OAuth relay `{relay}` is claimed by {}; refusing to guess",
            holders
                .iter()
                .map(|(pack, credential)| format!("`{pack}/{}`", credential.name))
                .collect::<Vec<_>>()
                .join(" and ")
        )),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LegacyRecordAdoption {
    Absent,
    Moved,
    Superseded,
}

pub(super) fn adopt_legacy_record(
    legacy: &str,
    credential: &CredentialDecl,
    pack: &str,
) -> Result<LegacyRecordAdoption, String> {
    if store::load(legacy)?.is_none() {
        return Ok(LegacyRecordAdoption::Absent);
    }
    let target = account(pack, &credential.name);
    let relocation = Relocation::begin(legacy, &target)?;
    let Some(auth) = store::load(legacy)? else {
        return Ok(LegacyRecordAdoption::Absent);
    };
    let outcome = if store::load(&target)?.is_some() {
        LegacyRecordAdoption::Superseded
    } else {
        relocation.carry_unsaved()?;
        store::save(&target, &auth)?;
        LegacyRecordAdoption::Moved
    };
    store::remove(legacy)?;
    relocation.source_removed();
    let _ = store::take_pending(&format!("{legacy}/pending"));
    Ok(outcome)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_absent_token_scope_means_everything_requested() {
        let requested = vec!["a.read".to_string(), "b.write".to_string()];
        assert_eq!(granted_scopes(None, &requested), requested);
        assert_eq!(granted_scopes(Some("  "), &requested), requested);
        assert_eq!(granted_scopes(Some("a.read"), &requested), vec!["a.read"]);
    }

    #[test]
    fn the_issuer_is_the_authorize_origin() {
        assert_eq!(
            issuer_of("https://dash.example.test/oauth2/auth").as_deref(),
            Some("https://dash.example.test")
        );
    }
}
