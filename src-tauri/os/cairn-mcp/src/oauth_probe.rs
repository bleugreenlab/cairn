//! MCP endpoint auth discovery before an authorization flow starts.

use reqwest_oauth as reqwest;

use cairn_core::security::mcp_oauth::{
    oauth_http_client, parse_www_authenticate, store, WwwAuthenticate,
};

/// Probe a protected MCP endpoint, returning the parsed `WWW-Authenticate`
/// challenge when the server answers `401`/`403`. A non-401/403 response means
/// the endpoint did not demand authorization here.
pub struct Probe {
    pub requires_auth: bool,
    pub challenge: WwwAuthenticate,
}

/// A stateless MCP `server/discover` request. The request carries the protocol
/// version and client identity in `_meta`, so it is valid without a preceding
/// initialization handshake while still reaching POST-only authorization middleware.
const DISCOVER_PROBE_BODY: &str = r#"{"jsonrpc":"2.0","id":1,"method":"server/discover","params":{"_meta":{"io.modelcontextprotocol/protocolVersion":"2026-07-28","io.modelcontextprotocol/clientInfo":{"name":"cairn","version":"0"},"io.modelcontextprotocol/clientCapabilities":{}}}}"#;

/// Probe the endpoint for an auth challenge. Tries a stateless `server/discover` POST first
/// (the streamable-HTTP case), then falls back to a GET (legacy SSE endpoints
/// that challenge on the stream open). Returns the first response that demands
/// authorization; otherwise the POST result.
pub async fn probe_endpoint(url: &str) -> Result<Probe, String> {
    let client = oauth_http_client().await?;
    let post = probe_request(client, url, true).await;
    if matches!(post, Some(ref p) if p.requires_auth) {
        return Ok(post.unwrap());
    }
    if let Some(get) = probe_request(client, url, false).await {
        if get.requires_auth {
            return Ok(get);
        }
    }
    post.ok_or_else(|| format!("Probe request to '{url}' failed"))
}

/// The result of a quick auth probe, for the settings status view. The third
/// arm matters: a probe that times out or fails at the transport level is NOT
/// the same as a server that answered "no auth needed". Collapsing the two (the
/// old `bool` did) let a slow or briefly-unreachable server look like it needs
/// no authorization, which hid the Authorize affordance and left a remote
/// server with no usable token unrecoverable from the UI.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProbeOutcome {
    /// The endpoint answered `401`/`403`: it demands authorization.
    RequiresAuth,
    /// The endpoint answered and did NOT demand auth (public, or gated by a
    /// static bearer header rather than OAuth).
    NoAuth,
    /// The endpoint could not be reached (timeout or transport error) on either
    /// attempt, so whether it requires auth is unknown.
    Unknown,
}

impl ProbeOutcome {
    /// Map a probe outcome to the OAuth affordance for a remote server we hold
    /// no usable token for. A server that demands auth — *or that we could not
    /// reach to find out* — gets the Authorize affordance; only a definitive
    /// non-auth answer suppresses it. This keeps a flaky or slow probe from
    /// erasing the one control a user needs to (re-)authorize a server.
    pub fn into_unauthenticated_status(self) -> store::OAuthStatus {
        match self {
            ProbeOutcome::RequiresAuth | ProbeOutcome::Unknown => store::OAuthStatus::needs_auth(),
            ProbeOutcome::NoAuth => store::OAuthStatus::none(),
        }
    }
}

/// Quick check of whether an endpoint requires OAuth, for the settings status
/// view. Uses a short timeout so the settings page never blocks on a slow or
/// unreachable server. A transport error or timeout on both attempts yields
/// [`ProbeOutcome::Unknown`] (NOT a definitive "no auth"), so the caller can
/// still offer authorization for a server it otherwise cannot use.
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
    // Neither attempt saw an auth challenge. Only call it a definitive "no auth"
    // when at least one request actually completed; if both failed at the
    // transport level we genuinely don't know.
    if post.is_some() || get.is_some() {
        ProbeOutcome::NoAuth
    } else {
        ProbeOutcome::Unknown
    }
}

/// One probe request (POST `server/discover` or GET), parsing any challenge header.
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
    // Short, so the settings page never waits on a slow or unreachable server.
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
        // A server that demands auth, or one we couldn't reach to find out,
        // both surface the Authorize affordance; only a definitive non-auth
        // answer suppresses it.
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
