use reqwest_oauth as reqwest;

use cairn_core::security::mcp_oauth::{
    oauth_http_client, parse_www_authenticate, store, WwwAuthenticate,
};

pub struct Probe {
    pub requires_auth: bool,
    pub challenge: WwwAuthenticate,
}

// WHY: sent without a prior `initialize` so POST-only auth middleware is reached;
// the protocol version and client identity ride in `_meta`.
const DISCOVER_PROBE_BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"cairn","version":"0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#;

pub async fn probe_endpoint(url: &str) -> Result<Probe, String> {
    let client = oauth_http_client().await?;
    let post = probe_request(client, url, true).await;
    if matches!(post, Some(ref p) if p.requires_auth) {
        return Ok(post.unwrap());
    }
    // WHY: legacy SSE endpoints challenge only when the GET stream opens.
    if let Some(get) = probe_request(client, url, false).await {
        if get.requires_auth {
            return Ok(get);
        }
    }
    post.ok_or_else(|| format!("Probe request to '{url}' failed"))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeOutcome {
    RequiresAuth,
    NoAuth,
    Unknown,
}

impl ProbeOutcome {
    pub fn into_unauthenticated_status(self) -> store::OAuthStatus {
        match self {
            ProbeOutcome::RequiresAuth | ProbeOutcome::Unknown => store::OAuthStatus::needs_auth(),
            ProbeOutcome::NoAuth => store::OAuthStatus::none(),
        }
    }
}

pub async fn probe_requires_auth_quick(url: &str) -> ProbeOutcome {
    let Ok(client) = oauth_http_client().await else {
        return ProbeOutcome::Unknown;
    };
    let post = probe_request(client, url, true).await;
    if matches!(post, Some(ref p) if p.requires_auth) {
        return ProbeOutcome::RequiresAuth;
    }
    let get = probe_request(client, url, false).await;
    if matches!(get, Some(ref p) if p.requires_auth) {
        return ProbeOutcome::RequiresAuth;
    }
    if post.is_some() || get.is_some() {
        ProbeOutcome::NoAuth
    } else {
        ProbeOutcome::Unknown
    }
}

async fn probe_request(client: &reqwest::Client, url: &str, post: bool) -> Option<Probe> {
    let builder = if post {
        client
            .post(url)
            .header(
                reqwest::header::ACCEPT,
                "application/json, text/event-stream",
            )
            .header(reqwest::header::CONTENT_TYPE, "application/json")
            .body(DISCOVER_PROBE_BODY)
    } else {
        client.get(url).header(
            reqwest::header::ACCEPT,
            "application/json, text/event-stream",
        )
    };
    let resp = builder
        .timeout(std::time::Duration::from_secs(8))
        .send()
        .await
        .ok()?;
    let requires_auth = resp.status() == reqwest::StatusCode::UNAUTHORIZED
        || resp.status() == reqwest::StatusCode::FORBIDDEN;
    let challenge = resp
        .headers()
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|v| v.to_str().ok())
        .map(parse_www_authenticate)
        .unwrap_or_default();
    Some(Probe {
        requires_auth,
        challenge,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn probe_outcome_offers_auth_unless_definitively_unprotected() {
        assert_eq!(
            ProbeOutcome::RequiresAuth
                .into_unauthenticated_status()
                .state,
            "needs_auth"
        );
        assert_eq!(
            ProbeOutcome::Unknown.into_unauthenticated_status().state,
            "needs_auth"
        );
        assert_eq!(
            ProbeOutcome::NoAuth.into_unauthenticated_status().state,
            "none"
        );
    }
}
