#[derive(Debug, Clone)]
pub struct ApiConfig {
    pub base_url: String,
}

impl Default for ApiConfig {
    fn default() -> Self {
        let base = std::env::var("CAIRN_API_URL")
            .unwrap_or_else(|_| "https://api.cairn.computer".to_string());
        Self { base_url: base }
    }
}

impl ApiConfig {
    #[cfg(any(test, feature = "test-utils"))]
    pub fn at(base_url: impl Into<String>) -> Self {
        Self {
            base_url: base_url.into(),
        }
    }

    pub fn relay_url(&self) -> String {
        format!("{}/relay", self.base_url.trim_end_matches('/'))
    }

    pub fn runner_registration_url(&self) -> String {
        format!("{}/runners/register", self.base_url.trim_end_matches('/'))
    }

    pub fn approvals_url(&self, path: &str) -> String {
        format!(
            "{}/approvals/{}",
            self.base_url.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    }

    pub fn jwks_url(&self) -> String {
        format!(
            "{}/.well-known/jwks.json",
            self.base_url.trim_end_matches('/')
        )
    }

    pub fn base_url(&self) -> &str {
        self.base_url.trim_end_matches('/')
    }

    pub fn device_refresh_url(&self) -> String {
        format!("{}/tokens/device/refresh", self.base_url)
    }

    pub fn device_url(&self, device_id: &str) -> String {
        format!("{}/tokens/device/{}", self.base_url, device_id)
    }

    pub fn device_orgs_url(&self) -> String {
        format!("{}/tokens/device/orgs", self.base_url)
    }

    pub fn anon_device_url(&self) -> String {
        format!("{}/tokens/device/anonymous", self.base_url())
    }

    pub fn org_token_url(&self) -> String {
        format!("{}/tokens/issue", self.base_url)
    }

    pub fn bug_report_url(&self) -> String {
        std::env::var("CAIRN_BUG_REPORT_URL")
            .ok()
            .filter(|url| !url.trim().is_empty())
            .unwrap_or_else(|| format!("{}/bugs/reports", self.base_url()))
    }
}

// WHY: Read claims only to identify the approval audience; the service authenticates the token on every request.
#[derive(Clone, PartialEq, Eq)]
pub struct RunnerCredential {
    token: String,
    runner_id: String,
    org_id: String,
}

impl std::fmt::Debug for RunnerCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RunnerCredential")
            .field("runner_id", &self.runner_id)
            .field("org_id", &self.org_id)
            .finish_non_exhaustive()
    }
}

impl RunnerCredential {
    pub fn parse(token: &str) -> Result<Self, String> {
        use base64::Engine as _;
        let token = token.trim();
        let payload = token
            .split('.')
            .nth(1)
            .filter(|_| token.split('.').count() == 3)
            .ok_or_else(|| "the runner token is not a JWT".to_string())?;
        let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(payload)
            .map_err(|_| "the runner token's payload is not base64url".to_string())?;
        #[derive(serde::Deserialize)]
        struct Claims {
            sub: String,
            org_id: String,
        }
        let claims: Claims = serde_json::from_slice(&bytes)
            .map_err(|_| "the runner token names no runner and organization".to_string())?;
        let runner_id = claims
            .sub
            .strip_prefix("runner:")
            .filter(|id| !id.trim().is_empty())
            .ok_or_else(|| "the runner token's subject is not a runner".to_string())?;
        if claims.org_id.trim().is_empty() {
            return Err("the runner token names no organization".to_string());
        }
        Ok(Self {
            token: token.to_string(),
            runner_id: runner_id.to_string(),
            org_id: claims.org_id,
        })
    }

    pub fn token(&self) -> &str {
        &self.token
    }

    pub fn runner_id(&self) -> &str {
        &self.runner_id
    }

    pub fn org_id(&self) -> &str {
        &self.org_id
    }

    pub fn audience(&self) -> String {
        format!("cairn-runner:{}", self.runner_id)
    }
}

pub fn runner_credential() -> Result<RunnerCredential, String> {
    let token = std::env::var("CAIRN_RUNNER_TOKEN")
        .ok()
        .filter(|token| !token.trim().is_empty())
        .ok_or_else(|| "CAIRN_RUNNER_TOKEN is unavailable".to_string())?;
    RunnerCredential::parse(&token)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn token(claims: serde_json::Value) -> String {
        use base64::Engine as _;
        let encode = |value: &[u8]| base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(value);
        format!(
            "{}.{}.sig",
            encode(br#"{"alg":"EdDSA"}"#),
            encode(claims.to_string().as_bytes())
        )
    }

    #[test]
    fn a_runner_token_names_its_runner_organization_and_audience() {
        let credential = RunnerCredential::parse(&token(serde_json::json!({
            "sub": "runner:runner-1", "org_id": "org-1", "type": "runner"
        })))
        .unwrap();
        assert_eq!(credential.runner_id(), "runner-1");
        assert_eq!(credential.org_id(), "org-1");
        assert_eq!(credential.audience(), "cairn-runner:runner-1");
        assert!(!format!("{credential:?}").contains("sig"));

        for bad in [
            token(serde_json::json!({"sub": "user-1", "org_id": "org-1"})),
            token(serde_json::json!({"sub": "runner:", "org_id": "org-1"})),
            token(serde_json::json!({"sub": "runner:r", "org_id": ""})),
            token(serde_json::json!({"sub": "runner:r"})),
            "not-a-jwt".to_string(),
        ] {
            assert!(RunnerCredential::parse(&bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn approvals_and_jwks_urls_hang_off_the_base() {
        let config = ApiConfig {
            base_url: "https://api.cairn.computer/".to_string(),
        };
        assert_eq!(
            config.approvals_url("/challenges/apr_1"),
            "https://api.cairn.computer/approvals/challenges/apr_1"
        );
        assert_eq!(
            config.jwks_url(),
            "https://api.cairn.computer/.well-known/jwks.json"
        );
    }
}
