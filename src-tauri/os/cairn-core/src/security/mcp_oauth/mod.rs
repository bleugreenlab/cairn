pub(crate) mod login_lease;
pub mod store;

pub use login_lease::{drain_renewals, login_scopes, retry_unsaved_renewals};

use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use base64::Engine;
use rand::RngCore;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const OAUTH_HTTP_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

pub(crate) const EXPIRY_SKEW_SECS: i64 = 60;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct WwwAuthenticate {
    pub resource_metadata: Option<String>,
    pub scope: Option<String>,
    error: Option<String>,
}

pub fn validate_callback_issuer(
    expected: &str,
    received: Option<&str>,
    issuer_parameter_supported: bool,
) -> Result<(), String> {
    match received {
        Some(issuer) if issuer == expected => Ok(()),
        Some(issuer) => Err(format!(
            "Authorization issuer mismatch: expected '{expected}', received '{issuer}'; aborting"
        )),
        None if issuer_parameter_supported => {
            Err("Authorization callback omitted required issuer (`iss`); aborting".to_string())
        }
        None => Ok(()),
    }
}

impl WwwAuthenticate {
    pub fn is_insufficient_scope(&self) -> bool {
        self.error.as_deref() == Some("insufficient_scope")
    }
}

pub fn parse_www_authenticate(header: &str) -> WwwAuthenticate {
    let mut out = WwwAuthenticate::default();
    let rest = match header.split_once(char::is_whitespace) {
        Some((scheme, params)) if !scheme.contains('=') => params,
        _ => header,
    };
    for (key, value) in parse_auth_params(rest) {
        match key.as_str() {
            "resource_metadata" => out.resource_metadata = Some(value),
            "scope" => out.scope = Some(value),
            "error" => out.error = Some(value),
            _ => {}
        }
    }
    out
}

fn parse_auth_params(input: &str) -> Vec<(String, String)> {
    let mut params = Vec::new();
    let bytes = input.as_bytes();
    let mut i = 0;
    while i < bytes.len() {
        while i < bytes.len() && (bytes[i] == b',' || bytes[i].is_ascii_whitespace()) {
            i += 1;
        }
        let key_start = i;
        while i < bytes.len() && bytes[i] != b'=' {
            i += 1;
        }
        if i >= bytes.len() {
            break;
        }
        let key = input[key_start..i].trim().to_string();
        i += 1;
        let value = if i < bytes.len() && bytes[i] == b'"' {
            i += 1;
            let val_start = i;
            while i < bytes.len() && bytes[i] != b'"' {
                i += 1;
            }
            let v = input[val_start..i].to_string();
            if i < bytes.len() {
                i += 1;
            }
            v
        } else {
            let val_start = i;
            while i < bytes.len() && bytes[i] != b',' {
                i += 1;
            }
            input[val_start..i].trim().to_string()
        };
        if !key.is_empty() {
            params.push((key, value));
        }
    }
    params
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct ProtectedResourceMetadata {
    #[serde(default)]
    pub resource: Option<String>,
    #[serde(default)]
    authorization_servers: Vec<String>,
    #[serde(default)]
    pub scopes_supported: Vec<String>,
}

fn parse_protected_resource_metadata(json: &str) -> Result<ProtectedResourceMetadata, String> {
    serde_json::from_str(json).map_err(|e| format!("Invalid protected resource metadata: {e}"))
}

pub fn select_authorization_server(prm: &ProtectedResourceMetadata) -> Option<String> {
    prm.authorization_servers.first().cloned()
}

pub fn prm_well_known_urls(resource_url: &str) -> Vec<String> {
    let Ok(url) = reqwest::Url::parse(resource_url) else {
        return Vec::new();
    };
    let origin = origin_string(&url);
    let path = url.path().trim_end_matches('/');
    let mut urls = Vec::new();
    if !path.is_empty() {
        urls.push(format!(
            "{origin}/.well-known/oauth-protected-resource{path}"
        ));
    }
    urls.push(format!("{origin}/.well-known/oauth-protected-resource"));
    urls
}

#[derive(Debug, Clone, Default, Deserialize)]
pub struct AuthServerMetadata {
    #[serde(default)]
    pub issuer: String,
    #[serde(default)]
    pub authorization_endpoint: String,
    #[serde(default)]
    pub token_endpoint: String,
    #[serde(default)]
    pub registration_endpoint: Option<String>,
    #[serde(default)]
    pub revocation_endpoint: Option<String>,
    #[serde(default)]
    pub scopes_supported: Vec<String>,
    #[serde(default)]
    code_challenge_methods_supported: Vec<String>,
    #[serde(default)]
    pub grant_types_supported: Vec<String>,
    #[serde(default)]
    pub authorization_response_iss_parameter_supported: bool,
}

fn parse_auth_server_metadata(json: &str) -> Result<AuthServerMetadata, String> {
    serde_json::from_str(json).map_err(|e| format!("Invalid authorization server metadata: {e}"))
}

fn supports_s256(meta: &AuthServerMetadata) -> bool {
    meta.code_challenge_methods_supported
        .iter()
        .any(|m| m == "S256")
}

fn as_metadata_urls(issuer: &str) -> Vec<String> {
    let Ok(url) = reqwest::Url::parse(issuer) else {
        return Vec::new();
    };
    let origin = origin_string(&url);
    let path = url.path().trim_end_matches('/');
    if path.is_empty() {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server"),
            format!("{origin}/.well-known/openid-configuration"),
        ]
    } else {
        vec![
            format!("{origin}/.well-known/oauth-authorization-server{path}"),
            format!("{origin}/.well-known/openid-configuration{path}"),
            format!("{origin}{path}/.well-known/openid-configuration"),
        ]
    }
}

pub fn canonical_resource_uri(url: &str) -> Result<String, String> {
    let parsed =
        reqwest::Url::parse(url).map_err(|e| format!("Invalid server URL '{url}': {e}"))?;
    let origin = origin_string(&parsed);
    let path = parsed.path().trim_end_matches('/');
    Ok(format!("{origin}{path}"))
}

pub fn resource_covers(resource: &str, url: &str) -> bool {
    let (Ok(resource), Ok(url)) = (reqwest::Url::parse(resource), reqwest::Url::parse(url)) else {
        return false;
    };
    if origin_string(&resource) != origin_string(&url) {
        return false;
    }
    let base = resource.path().trim_end_matches('/');
    let path = url.path().trim_end_matches('/');
    path == base
        || path
            .strip_prefix(base)
            .is_some_and(|rest| rest.starts_with('/'))
}

fn origin_string(url: &reqwest::Url) -> String {
    let scheme = url.scheme();
    let host = url.host_str().unwrap_or("");
    match url.port() {
        // WHY: `Url::port()` is None for the scheme's default port.
        Some(port) => format!("{scheme}://{host}:{port}"),
        None => format!("{scheme}://{host}"),
    }
}

fn is_secure_endpoint(url: &str) -> bool {
    match reqwest::Url::parse(url) {
        Ok(u) if u.scheme() == "https" => true,
        Ok(u) if u.scheme() == "http" => is_loopback_host(u.host_str()),
        _ => false,
    }
}

fn is_loopback_host(host: Option<&str>) -> bool {
    matches!(host, Some("127.0.0.1") | Some("localhost") | Some("[::1]"))
}

pub fn choose_scope(
    requested: &[String],
    challenge_scope: Option<&str>,
    prm_scopes: &[String],
    as_scopes: &[String],
) -> Option<String> {
    if !requested.is_empty() {
        return Some(requested.join(" "));
    }
    if let Some(scope) = challenge_scope {
        let trimmed = scope.trim();
        if !trimmed.is_empty() {
            return Some(trimmed.to_string());
        }
    }
    if !prm_scopes.is_empty() {
        return Some(prm_scopes.join(" "));
    }
    if !as_scopes.is_empty() {
        return Some(as_scopes.join(" "));
    }
    None
}

#[derive(Debug, Clone)]
pub struct Pkce {
    pub verifier: String,
    pub challenge: String,
    pub method: &'static str,
}

pub fn generate_pkce() -> Pkce {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    let verifier = URL_SAFE_NO_PAD.encode(bytes);
    let challenge = URL_SAFE_NO_PAD.encode(Sha256::digest(verifier.as_bytes()));
    Pkce {
        verifier,
        challenge,
        method: "S256",
    }
}

pub fn generate_state() -> String {
    let mut bytes = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut bytes);
    URL_SAFE_NO_PAD.encode(bytes)
}

pub fn build_authorize_url(
    authorization_endpoint: &str,
    client_id: &str,
    redirect_uri: &str,
    resource: &str,
    state: &str,
    code_challenge: &str,
    scope: Option<&str>,
) -> Result<String, String> {
    let mut url = reqwest::Url::parse(authorization_endpoint)
        .map_err(|e| format!("Invalid authorization endpoint: {e}"))?;
    {
        let mut q = url.query_pairs_mut();
        q.append_pair("response_type", "code");
        q.append_pair("client_id", client_id);
        q.append_pair("redirect_uri", redirect_uri);
        q.append_pair("state", state);
        q.append_pair("code_challenge", code_challenge);
        q.append_pair("code_challenge_method", "S256");
        if !resource.is_empty() {
            q.append_pair("resource", resource);
        }
        if let Some(scope) = scope {
            q.append_pair("scope", scope);
        }
    }
    Ok(url.to_string())
}

#[derive(Debug, Clone)]
pub struct TokenSet {
    pub access_token: String,
    pub refresh_token: Option<String>,
    pub expires_at: Option<i64>,
    pub scope: Option<String>,
    pub token_type: String,
}

#[derive(Debug, Deserialize)]
struct TokenResponseBody {
    access_token: String,
    #[serde(default)]
    token_type: Option<String>,
    #[serde(default)]
    expires_in: Option<i64>,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    scope: Option<String>,
}

impl TokenResponseBody {
    fn into_token_set(self, prior_refresh: Option<String>) -> TokenSet {
        let expires_at = self
            .expires_in
            .map(|secs| chrono::Utc::now().timestamp() + secs);
        TokenSet {
            access_token: self.access_token,
            // WHY: a non-rotating server omits the refresh token from a refresh response,
            // and the prior one stays valid.
            refresh_token: self.refresh_token.or(prior_refresh),
            expires_at,
            scope: self.scope,
            token_type: self.token_type.unwrap_or_else(|| "Bearer".to_string()),
        }
    }
}

pub async fn oauth_http_client() -> Result<&'static reqwest::Client, String> {
    static CLIENT: std::sync::OnceLock<Result<reqwest::Client, String>> =
        std::sync::OnceLock::new();
    if CLIENT.get().is_none() {
        cairn_tls::ready().await;
    }
    CLIENT
        .get_or_init(|| {
            cairn_tls::client_builder()
                .timeout(OAUTH_HTTP_TIMEOUT)
                .redirect(reqwest::redirect::Policy::none())
                .build()
                .map_err(|e| format!("Failed to build OAuth HTTP client: {e}"))
        })
        .as_ref()
        .map_err(Clone::clone)
}

#[allow(clippy::too_many_arguments)]
pub async fn exchange_code(
    token_endpoint: &str,
    client_id: &str,
    client_secret: Option<&str>,
    code: &str,
    code_verifier: &str,
    redirect_uri: &str,
    resource: &str,
) -> Result<TokenSet, String> {
    if !is_secure_endpoint(token_endpoint) {
        return Err(format!("Token endpoint must be HTTPS: {token_endpoint}"));
    }
    let client = oauth_http_client().await?;
    let mut form = vec![
        ("grant_type", "authorization_code".to_string()),
        ("code", code.to_string()),
        ("redirect_uri", redirect_uri.to_string()),
        ("client_id", client_id.to_string()),
        ("code_verifier", code_verifier.to_string()),
    ];
    if !resource.is_empty() {
        form.push(("resource", resource.to_string()));
    }
    if let Some(secret) = client_secret {
        form.push(("client_secret", secret.to_string()));
    }
    post_token_request(client, token_endpoint, &form, None)
        .await
        .map_err(|e| e.to_string())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TokenRequestError {
    Refused(String),
    Failed(String),
    NotSent(String),
}

impl std::fmt::Display for TokenRequestError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Refused(message) | Self::Failed(message) | Self::NotSent(message) => {
                f.write_str(message)
            }
        }
    }
}

pub async fn refresh_access_token(
    token_endpoint: &str,
    client_id: &str,
    client_secret: Option<&str>,
    refresh_token: &str,
    resource: &str,
    scope: Option<&str>,
) -> Result<TokenSet, TokenRequestError> {
    if !is_secure_endpoint(token_endpoint) {
        return Err(TokenRequestError::NotSent(format!(
            "Token endpoint must be HTTPS: {token_endpoint}"
        )));
    }
    let client = oauth_http_client()
        .await
        .map_err(TokenRequestError::NotSent)?;
    let mut form = vec![
        ("grant_type", "refresh_token".to_string()),
        ("refresh_token", refresh_token.to_string()),
        ("client_id", client_id.to_string()),
    ];
    if !resource.is_empty() {
        form.push(("resource", resource.to_string()));
    }
    if let Some(secret) = client_secret {
        form.push(("client_secret", secret.to_string()));
    }
    if let Some(scope) = scope {
        form.push(("scope", scope.to_string()));
    }
    post_token_request(
        client,
        token_endpoint,
        &form,
        Some(refresh_token.to_string()),
    )
    .await
}

async fn post_token_request(
    client: &reqwest::Client,
    token_endpoint: &str,
    form: &[(&str, String)],
    prior_refresh: Option<String>,
) -> Result<TokenSet, TokenRequestError> {
    let resp = client
        .post(token_endpoint)
        .form(form)
        .send()
        .await
        .map_err(|e| {
            let message = format!("Token request failed: {e}");
            if e.is_connect() || e.is_builder() {
                TokenRequestError::NotSent(message)
            } else {
                TokenRequestError::Failed(message)
            }
        })?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        let code = oauth_error_code(&body);
        let message = match code {
            Some(code) => format!("Token endpoint returned {status}: {code}"),
            None => format!("Token endpoint returned {status}"),
        };
        return Err(
            if matches!(
                status,
                reqwest::StatusCode::BAD_REQUEST | reqwest::StatusCode::UNAUTHORIZED
            ) && code == Some("invalid_grant")
            {
                TokenRequestError::Refused(message)
            } else {
                TokenRequestError::Failed(message)
            },
        );
    }
    // WHY: the body carries the new tokens and serde quotes the value it stumbled on, so neither
    // may reach this message.
    let parsed: TokenResponseBody = serde_json::from_str(&body).map_err(|e| {
        TokenRequestError::Failed(format!(
            "Token endpoint returned {status} with an unusable token response ({:?} error at line {}, column {})",
            e.classify(),
            e.line(),
            e.column()
        ))
    })?;
    Ok(parsed.into_token_set(prior_refresh))
}

const OAUTH_ERROR_CODES: [&str; 11] = [
    "access_denied",
    "invalid_client",
    "invalid_grant",
    "invalid_request",
    "invalid_scope",
    "invalid_target",
    "server_error",
    "slow_down",
    "temporarily_unavailable",
    "unauthorized_client",
    "unsupported_grant_type",
];

// WHY: only these fixed names are repeated, because a broken server or proxy can put anything,
// a credential included, in the field.
fn oauth_error_code(body: &str) -> Option<&'static str> {
    let body: serde_json::Value = serde_json::from_str(body).ok()?;
    let code = body.get("error")?.as_str()?;
    OAUTH_ERROR_CODES.into_iter().find(|known| *known == code)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TokenKind {
    Refresh,
    Access,
}

impl TokenKind {
    fn hint(self) -> &'static str {
        match self {
            Self::Refresh => "refresh_token",
            Self::Access => "access_token",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RevokeError {
    UnsupportedTokenType,
    Failed(String),
}

pub async fn revoke_token(
    revocation_endpoint: &str,
    client_id: &str,
    client_secret: Option<&str>,
    token: &str,
    kind: TokenKind,
) -> Result<(), RevokeError> {
    if !is_secure_endpoint(revocation_endpoint) {
        return Err(RevokeError::Failed(format!(
            "Revocation endpoint must be HTTPS: {revocation_endpoint}"
        )));
    }
    let client = oauth_http_client().await.map_err(RevokeError::Failed)?;
    let mut form = vec![
        ("token", token.to_string()),
        ("token_type_hint", kind.hint().to_string()),
        ("client_id", client_id.to_string()),
    ];
    if let Some(secret) = client_secret {
        form.push(("client_secret", secret.to_string()));
    }
    let resp = client
        .post(revocation_endpoint)
        .form(&form)
        .send()
        .await
        .map_err(|e| RevokeError::Failed(format!("Revocation request failed: {e}")))?;
    let status = resp.status();
    if status.is_success() {
        return Ok(());
    }
    let body = resp.text().await.unwrap_or_default();
    let code = serde_json::from_str::<serde_json::Value>(&body)
        .ok()
        .and_then(|v| v.get("error")?.as_str().map(str::to_string));
    if code.as_deref() == Some("unsupported_token_type") {
        return Err(RevokeError::UnsupportedTokenType);
    }
    Err(RevokeError::Failed(format!(
        "Revocation endpoint returned {status}: {body}"
    )))
}

pub async fn fetch_protected_resource_metadata(
    candidate_urls: &[String],
) -> Result<ProtectedResourceMetadata, String> {
    let client = oauth_http_client().await?;
    let mut last_err = String::from("no PRM candidate URLs");
    for url in candidate_urls {
        match fetch_json(client, url).await {
            Ok(body) => match parse_protected_resource_metadata(&body) {
                Ok(prm) => return Ok(prm),
                Err(e) => last_err = e,
            },
            Err(e) => last_err = e,
        }
    }
    Err(format!(
        "Protected resource metadata discovery failed: {last_err}"
    ))
}

pub async fn fetch_auth_server_metadata(issuer: &str) -> Result<AuthServerMetadata, String> {
    let client = oauth_http_client().await?;
    let mut last_err = String::from("no AS metadata candidate URLs");
    for url in as_metadata_urls(issuer) {
        match fetch_json(client, &url).await {
            Ok(body) => match parse_auth_server_metadata(&body) {
                Ok(meta) if meta.authorization_endpoint.is_empty() => {
                    last_err = format!("AS metadata at {url} has no authorization_endpoint");
                }
                Ok(meta) => {
                    if !supports_s256(&meta) {
                        return Err(format!(
                            "Authorization server {issuer} does not advertise PKCE S256 \
                             (code_challenge_methods_supported); refusing to proceed."
                        ));
                    }
                    return Ok(meta);
                }
                Err(e) => last_err = e,
            },
            Err(e) => last_err = e,
        }
    }
    Err(format!(
        "Authorization server metadata discovery failed: {last_err}"
    ))
}

async fn fetch_json(client: &reqwest::Client, url: &str) -> Result<String, String> {
    let resp = client
        .get(url)
        .header(reqwest::header::ACCEPT, "application/json")
        .send()
        .await
        .map_err(|e| format!("GET {url} failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("GET {url} returned {}", resp.status()));
    }
    resp.text()
        .await
        .map_err(|e| format!("Reading {url} failed: {e}"))
}

#[derive(Debug, Serialize)]
struct RegistrationRequest<'a> {
    client_name: &'a str,
    application_type: &'static str,
    redirect_uris: Vec<&'a str>,
    grant_types: Vec<&'a str>,
    response_types: Vec<&'a str>,
    token_endpoint_auth_method: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    scope: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct RegistrationResponse {
    client_id: String,
    #[serde(default)]
    client_secret: Option<String>,
}

#[derive(Debug, Clone)]
pub struct ClientCredentials {
    pub client_id: String,
    pub client_secret: Option<String>,
}

fn scoped_grant_types(supported: &[String]) -> Vec<&'static str> {
    if supported.is_empty() {
        return vec!["authorization_code", "refresh_token"];
    }
    let mut grants = vec!["authorization_code"];
    if supported.iter().any(|g| g == "refresh_token") {
        grants.push("refresh_token");
    }
    grants
}

pub async fn register_client(
    registration_endpoint: &str,
    redirect_uri: &str,
    client_name: &str,
    scope: Option<&str>,
    grant_types_supported: &[String],
) -> Result<ClientCredentials, String> {
    if !is_secure_endpoint(registration_endpoint) {
        return Err(format!(
            "Registration endpoint must be HTTPS: {registration_endpoint}"
        ));
    }
    let client = oauth_http_client().await?;
    let req = RegistrationRequest {
        client_name,
        application_type: "native",
        redirect_uris: vec![redirect_uri],
        grant_types: scoped_grant_types(grant_types_supported),
        response_types: vec!["code"],
        token_endpoint_auth_method: "none",
        scope,
    };
    let resp = client
        .post(registration_endpoint)
        .json(&req)
        .send()
        .await
        .map_err(|e| format!("Client registration request failed: {e}"))?;
    let status = resp.status();
    let body = resp.text().await.unwrap_or_default();
    if !status.is_success() {
        return Err(format!("Client registration returned {status}: {body}"));
    }
    // WHY: the body can carry the new client's secret, and serde quotes the value it stumbled on.
    let parsed: RegistrationResponse = serde_json::from_str(&body).map_err(|e| {
        format!(
            "Invalid client registration response ({:?} error at line {}, column {})",
            e.classify(),
            e.line(),
            e.column()
        )
    })?;
    Ok(ClientCredentials {
        client_id: parsed.client_id,
        client_secret: parsed.client_secret,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_www_authenticate_extracts_resource_metadata_and_scope() {
        let header = r#"Bearer resource_metadata="https://api.example.com/.well-known/oauth-protected-resource", scope="read write""#;
        let w = parse_www_authenticate(header);
        assert_eq!(
            w.resource_metadata.as_deref(),
            Some("https://api.example.com/.well-known/oauth-protected-resource")
        );
        assert_eq!(w.scope.as_deref(), Some("read write"));
        assert!(w.error.is_none());
        assert!(!w.is_insufficient_scope());
    }

    #[test]
    fn parse_www_authenticate_handles_bare_values_and_no_scheme() {
        let w = parse_www_authenticate("error=invalid_token");
        assert_eq!(w.error.as_deref(), Some("invalid_token"));
    }

    #[test]
    fn prm_parse_and_select_first_server() {
        let json = r#"{"resource":"https://api.example.com","authorization_servers":["https://auth.example.com","https://auth2.example.com"],"scopes_supported":["read","write"]}"#;
        let prm = parse_protected_resource_metadata(json).unwrap();
        assert_eq!(
            select_authorization_server(&prm).as_deref(),
            Some("https://auth.example.com")
        );
        assert_eq!(prm.scopes_supported, vec!["read", "write"]);
    }

    #[test]
    fn prm_well_known_urls_are_path_aware_then_root() {
        let urls = prm_well_known_urls("https://api.example.com/mcp/v1");
        assert_eq!(
            urls,
            vec![
                "https://api.example.com/.well-known/oauth-protected-resource/mcp/v1".to_string(),
                "https://api.example.com/.well-known/oauth-protected-resource".to_string(),
            ]
        );
        let urls = prm_well_known_urls("https://api.example.com");
        assert_eq!(
            urls,
            vec!["https://api.example.com/.well-known/oauth-protected-resource".to_string()]
        );
    }

    #[test]
    fn as_metadata_urls_priority_order_with_path() {
        let urls = as_metadata_urls("https://auth.example.com/tenant1");
        assert_eq!(
            urls,
            vec![
                "https://auth.example.com/.well-known/oauth-authorization-server/tenant1"
                    .to_string(),
                "https://auth.example.com/.well-known/openid-configuration/tenant1".to_string(),
                "https://auth.example.com/tenant1/.well-known/openid-configuration".to_string(),
            ]
        );
    }

    #[test]
    fn as_metadata_urls_root_issuer() {
        let urls = as_metadata_urls("https://auth.example.com");
        assert_eq!(
            urls,
            vec![
                "https://auth.example.com/.well-known/oauth-authorization-server".to_string(),
                "https://auth.example.com/.well-known/openid-configuration".to_string(),
            ]
        );
    }

    #[test]
    fn s256_required() {
        let mut meta = AuthServerMetadata {
            code_challenge_methods_supported: vec!["plain".to_string()],
            ..Default::default()
        };
        assert!(!supports_s256(&meta));
        meta.code_challenge_methods_supported
            .push("S256".to_string());
        assert!(supports_s256(&meta));
    }

    #[test]
    fn canonical_resource_uri_normalizes() {
        assert_eq!(
            canonical_resource_uri("HTTPS://API.Example.com:443/mcp/").unwrap(),
            "https://api.example.com/mcp"
        );
        assert_eq!(
            canonical_resource_uri("https://api.example.com/").unwrap(),
            "https://api.example.com"
        );
        assert_eq!(
            canonical_resource_uri("https://api.example.com:8443/mcp#frag").unwrap(),
            "https://api.example.com:8443/mcp"
        );
    }

    #[test]
    fn a_resource_covers_only_its_own_origin_and_the_paths_beneath_it() {
        let origin = "https://mcp.example.com";
        assert!(resource_covers(origin, "https://mcp.example.com/mcp"));
        assert!(resource_covers(origin, "https://MCP.example.com:443/"));
        let mounted = "https://mcp.example.com/mcp";
        assert!(resource_covers(mounted, "https://mcp.example.com/mcp/"));
        assert!(resource_covers(
            mounted,
            "https://mcp.example.com/mcp/v2?x=1"
        ));
        assert!(!resource_covers(mounted, "https://mcp.example.com/mcpx"));
        assert!(!resource_covers(mounted, "https://mcp.example.com/"));
        assert!(!resource_covers(origin, "https://other.example.com/mcp"));
        assert!(!resource_covers(origin, "http://mcp.example.com/mcp"));
        assert!(!resource_covers(origin, "https://mcp.example.com:8443/mcp"));
        assert!(!resource_covers("", "https://mcp.example.com/mcp"));
    }

    #[test]
    fn auth_server_metadata_reads_the_revocation_endpoint() {
        let meta = parse_auth_server_metadata(
            r#"{"issuer":"https://a","revocation_endpoint":"https://a/revoke"}"#,
        )
        .unwrap();
        assert_eq!(
            meta.revocation_endpoint.as_deref(),
            Some("https://a/revoke")
        );
        let meta = parse_auth_server_metadata(r#"{"issuer":"https://a"}"#).unwrap();
        assert_eq!(meta.revocation_endpoint, None);
    }

    #[test]
    fn is_secure_endpoint_https_and_loopback() {
        assert!(is_secure_endpoint("https://auth.example.com/token"));
        assert!(is_secure_endpoint("http://127.0.0.1:8080/token"));
        assert!(is_secure_endpoint("http://localhost/token"));
        assert!(!is_secure_endpoint("http://auth.example.com/token"));
        assert!(!is_secure_endpoint("ftp://auth.example.com"));
    }

    #[test]
    fn choose_scope_strategy() {
        assert_eq!(
            choose_scope(&["a".into(), "b".into()], Some("x"), &["y".into()], &[]),
            Some("a b".to_string())
        );
        assert_eq!(
            choose_scope(&[], Some("read write"), &["y".into()], &[]),
            Some("read write".to_string())
        );
        assert_eq!(
            choose_scope(&[], None, &["p1".into(), "p2".into()], &["a".into()]),
            Some("p1 p2".to_string())
        );
        assert_eq!(
            choose_scope(&[], None, &[], &["a1".into()]),
            Some("a1".to_string())
        );
        assert_eq!(choose_scope(&[], None, &[], &[]), None);
        assert_eq!(choose_scope(&[], Some("   "), &[], &[]), None);
    }

    #[test]
    fn pkce_challenge_is_s256_of_verifier() {
        let pkce = generate_pkce();
        let expected = URL_SAFE_NO_PAD.encode(Sha256::digest(pkce.verifier.as_bytes()));
        assert_eq!(pkce.challenge, expected);
    }

    #[test]
    fn scoped_grant_types_filters_to_advertised() {
        assert_eq!(
            scoped_grant_types(&["authorization_code".to_string()]),
            vec!["authorization_code"]
        );
        assert_eq!(
            scoped_grant_types(&[
                "authorization_code".to_string(),
                "refresh_token".to_string()
            ]),
            vec!["authorization_code", "refresh_token"]
        );
        assert_eq!(
            scoped_grant_types(&[]),
            vec!["authorization_code", "refresh_token"]
        );
    }

    #[test]
    fn callback_issuer_follows_advertised_support_and_always_rejects_mismatch() {
        let expected = "https://auth.example.com/tenant";
        assert!(validate_callback_issuer(expected, Some(expected), true).is_ok());
        assert!(
            validate_callback_issuer(expected, Some("https://evil.example.com/tenant"), false)
                .unwrap_err()
                .contains("issuer mismatch")
        );
        assert!(validate_callback_issuer(expected, None, true)
            .unwrap_err()
            .contains("omitted required issuer"));
        assert!(validate_callback_issuer(expected, None, false).is_ok());
    }

    #[test]
    fn auth_server_metadata_models_callback_issuer_support() {
        let advertised = parse_auth_server_metadata(
            r#"{"authorization_response_iss_parameter_supported":true}"#,
        )
        .unwrap();
        assert!(advertised.authorization_response_iss_parameter_supported);

        let legacy = parse_auth_server_metadata("{}").unwrap();
        assert!(!legacy.authorization_response_iss_parameter_supported);
    }

    #[test]
    fn build_authorize_url_binds_resource_state_and_pkce() {
        let url = build_authorize_url(
            "https://auth.example.com/authorize",
            "client123",
            "http://127.0.0.1:5000/callback",
            "https://api.example.com/mcp",
            "state-xyz",
            "challenge-abc",
            Some("read write"),
        )
        .unwrap();
        let parsed = reqwest::Url::parse(&url).unwrap();
        let pairs: std::collections::HashMap<_, _> = parsed.query_pairs().into_owned().collect();
        assert_eq!(pairs.get("response_type").map(String::as_str), Some("code"));
        assert_eq!(
            pairs.get("client_id").map(String::as_str),
            Some("client123")
        );
        assert_eq!(
            pairs.get("resource").map(String::as_str),
            Some("https://api.example.com/mcp")
        );
        assert_eq!(pairs.get("state").map(String::as_str), Some("state-xyz"));
        assert_eq!(
            pairs.get("code_challenge_method").map(String::as_str),
            Some("S256")
        );
        assert_eq!(pairs.get("scope").map(String::as_str), Some("read write"));
    }

    #[test]
    fn build_authorize_url_omits_scope_when_none() {
        let url = build_authorize_url(
            "https://auth.example.com/authorize",
            "c",
            "http://127.0.0.1:5000/callback",
            "https://api.example.com",
            "s",
            "ch",
            None,
        )
        .unwrap();
        assert!(!url.contains("scope="));
    }

    #[test]
    fn token_response_computes_absolute_expiry_and_keeps_prior_refresh() {
        let body = TokenResponseBody {
            access_token: "at".into(),
            token_type: None,
            expires_in: Some(3600),
            refresh_token: None,
            scope: Some("read".into()),
        };
        let before = chrono::Utc::now().timestamp();
        let set = body.into_token_set(Some("old-refresh".into()));
        assert_eq!(set.refresh_token.as_deref(), Some("old-refresh"));
        let expires_at = set.expires_at.unwrap();
        assert!(expires_at >= before + 3600 && expires_at <= before + 3601 + 2);
    }
}
