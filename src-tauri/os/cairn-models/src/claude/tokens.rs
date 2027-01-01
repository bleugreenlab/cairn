use serde_json::{Map, Value};

use crate::accounts::sign_in::{
    SignInExpiry, SignInExpirySource, CLAUDE_REFRESH_EXPIRES_AT_FIELD,
    CLAUDE_REFRESH_EXPIRY_SOURCE_FIELD, INFERRED_SIGN_IN_LIFETIME_SECS,
};
use crate::accounts::{ApiProvider, ProviderAccount, ProviderAuth};
use crate::interface::session::SecretEnv;

pub const GENERATION_FIELD: &str = "cairn_refresh_generation";

pub const PUBLISHED_AT_FIELD: &str = "cairn_published_at";

pub const OAUTH_TOKEN_ENV: &str = "CLAUDE_CODE_OAUTH_TOKEN";

pub const OAUTH_401_WAIT_ENV: &str = "CLAUDE_CODE_OAUTH_401_WAIT_MS";
pub const OAUTH_401_WAIT_MS: u64 = 20_000;

#[derive(Clone, PartialEq)]
pub struct ClaudeOAuth(Map<String, Value>);

impl ClaudeOAuth {
    pub fn parse(json: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(json)
            .map_err(|e| format!("Claude OAuth credential is not JSON: {e}"))?;
        Self::from_value(value)
    }

    pub fn from_cli_credentials(json: &str) -> Result<Self, String> {
        let value: Value = serde_json::from_str(json)
            .map_err(|e| format!("Claude CLI credentials are not JSON: {e}"))?;
        let oauth = value
            .get("claudeAiOauth")
            .cloned()
            .ok_or_else(|| "Claude CLI credentials have no claudeAiOauth entry".to_string())?;
        Self::from_value(oauth)
    }

    fn from_value(value: Value) -> Result<Self, String> {
        let Value::Object(map) = value else {
            return Err("Claude OAuth credential is not an object".to_string());
        };
        let oauth = Self(map);
        if oauth.access_token().is_empty() {
            return Err("Claude OAuth credential has no access token".to_string());
        }
        Ok(oauth)
    }

    pub fn to_json(&self) -> String {
        Value::Object(self.0.clone()).to_string()
    }

    fn str_field(&self, name: &str) -> Option<&str> {
        self.0
            .get(name)
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    }

    pub fn access_token(&self) -> &str {
        self.str_field("accessToken").unwrap_or_default()
    }

    pub fn refresh_token(&self) -> Option<&str> {
        self.str_field("refreshToken")
    }

    pub fn visit_secret_values<E>(
        &self,
        mut visit: impl FnMut(&str) -> Result<(), E>,
    ) -> Result<(), E> {
        visit(self.access_token())?;
        if let Some(token) = self.str_field("refreshToken") {
            visit(token)?;
        }
        Ok(())
    }

    pub fn expires_at_ms(&self) -> Option<i64> {
        self.0.get("expiresAt").and_then(Value::as_i64)
    }

    pub fn scopes(&self) -> Vec<String> {
        self.0
            .get("scopes")
            .and_then(Value::as_array)
            .map(|scopes| {
                scopes
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default()
    }

    pub fn generation(&self) -> u64 {
        self.0
            .get(GENERATION_FIELD)
            .and_then(Value::as_u64)
            .unwrap_or(0)
    }

    pub fn published_at_ms(&self) -> Option<i64> {
        self.0.get(PUBLISHED_AT_FIELD).and_then(Value::as_i64)
    }

    pub fn sign_in_expiry(&self) -> Option<SignInExpiry> {
        SignInExpiry::from_claude_object(&self.0)
    }

    fn set_sign_in_expiry(&mut self, expires_at_ms: i64, source: SignInExpirySource) {
        self.0.insert(
            CLAUDE_REFRESH_EXPIRES_AT_FIELD.into(),
            Value::from(expires_at_ms),
        );
        self.0.insert(
            CLAUDE_REFRESH_EXPIRY_SOURCE_FIELD.into(),
            Value::from(source.as_str()),
        );
    }

    pub fn with_sign_in_expiry_recorded(mut self, now_ms: i64) -> Self {
        match self
            .0
            .get(CLAUDE_REFRESH_EXPIRES_AT_FIELD)
            .and_then(Value::as_i64)
        {
            Some(expires_at_ms) => {
                self.set_sign_in_expiry(expires_at_ms, SignInExpirySource::SignIn)
            }
            None => self.set_sign_in_expiry(
                now_ms.saturating_add(INFERRED_SIGN_IN_LIFETIME_SECS * 1000),
                SignInExpirySource::Inferred,
            ),
        }
        self
    }

    pub fn remaining_ms(&self, now_ms: i64) -> Option<i64> {
        self.expires_at_ms().map(|expires| expires - now_ms)
    }

    pub fn stamped(mut self, generation: u64, now_ms: i64) -> Self {
        self.0
            .insert(GENERATION_FIELD.into(), Value::from(generation));
        self.0
            .insert(PUBLISHED_AT_FIELD.into(), Value::from(now_ms));
        self
    }

    pub fn with_subscription_plan(&self, subscription_type: &str, tier: Option<&str>) -> Self {
        let mut next = self.clone();
        next.0
            .insert("subscriptionType".into(), Value::from(subscription_type));
        match tier {
            Some(tier) => {
                next.0.insert("rateLimitTier".into(), Value::from(tier));
            }
            None => {
                next.0.remove("rateLimitTier");
            }
        }
        next
    }

    pub fn with_subscription_plan_from(&self, current: &Self) -> Self {
        let mut next = self.clone();
        for field in ["subscriptionType", "rateLimitTier"] {
            match current.0.get(field) {
                Some(value) => {
                    next.0.insert(field.into(), value.clone());
                }
                None => {
                    next.0.remove(field);
                }
            }
        }
        next
    }

    pub fn rotated(
        &self,
        access_token: &str,
        refresh_token: Option<&str>,
        expires_at_ms: i64,
        refresh_expires_in_secs: Option<i64>,
        scopes: Option<Vec<String>>,
        now_ms: i64,
    ) -> Self {
        let mut next = self.clone();
        next.0
            .insert("accessToken".into(), Value::from(access_token));
        if let Some(refresh) = refresh_token.filter(|r| !r.is_empty()) {
            next.0.insert("refreshToken".into(), Value::from(refresh));
        }
        next.0
            .insert("expiresAt".into(), Value::from(expires_at_ms));
        if let Some(secs) = refresh_expires_in_secs.filter(|secs| *secs > 0) {
            next.set_sign_in_expiry(
                now_ms.saturating_add(secs.saturating_mul(1000)),
                SignInExpirySource::Provider,
            );
        }
        if let Some(scopes) = scopes.filter(|s| !s.is_empty()) {
            next.0.insert("scopes".into(), Value::from(scopes));
        }
        next.stamped(self.generation().saturating_add(1), now_ms)
    }
}

impl std::fmt::Debug for ClaudeOAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ClaudeOAuth")
            .field("generation", &self.generation())
            .field("expires_at_ms", &self.expires_at_ms())
            .field("has_refresh_token", &self.refresh_token().is_some())
            .finish()
    }
}

pub fn stored_claude_oauth(account: &ProviderAccount) -> Option<Result<ClaudeOAuth, String>> {
    match (&account.api_provider, &account.auth) {
        (ApiProvider::Anthropic, ProviderAuth::ClaudeProfile { oauth: Some(json) }) => {
            Some(ClaudeOAuth::parse(json))
        }
        _ => None,
    }
}

#[derive(Debug)]
pub struct ClaudeSessionCredential {
    pub env: SecretEnv,
    pub generation: u64,
    pub published_at_ms: Option<i64>,
}

impl ClaudeSessionCredential {
    pub fn for_launch(oauth: &ClaudeOAuth, home: &std::path::Path) -> Self {
        Self {
            env: SecretEnv::new()
                .with(OAUTH_TOKEN_ENV, oauth.access_token())
                .with("CLAUDE_CONFIG_DIR", home.to_string_lossy())
                .with(OAUTH_401_WAIT_ENV, OAUTH_401_WAIT_MS.to_string()),
            generation: oauth.generation(),
            published_at_ms: oauth.published_at_ms(),
        }
    }

    pub fn for_push(oauth: &ClaudeOAuth) -> Self {
        Self {
            env: SecretEnv::new().with(OAUTH_TOKEN_ENV, oauth.access_token()),
            generation: oauth.generation(),
            published_at_ms: oauth.published_at_ms(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CLI_FILE: &str = r#"{"claudeAiOauth":{"accessToken":"at-1","refreshToken":"rt-1","expiresAt":1000,"scopes":["user:inference","user:profile"],"subscriptionType":"max","rateLimitTier":"default_claude_max_20x"}}"#;

    #[test]
    fn harvests_the_cli_object_verbatim() {
        let oauth = ClaudeOAuth::from_cli_credentials(CLI_FILE).unwrap();
        assert_eq!(oauth.access_token(), "at-1");
        assert_eq!(oauth.refresh_token(), Some("rt-1"));
        assert_eq!(oauth.expires_at_ms(), Some(1000));
        assert_eq!(oauth.scopes(), vec!["user:inference", "user:profile"]);
        assert_eq!(oauth.generation(), 0);
        let stored = ClaudeOAuth::parse(&oauth.clone().stamped(1, 5).to_json()).unwrap();
        assert_eq!(stored.generation(), 1);
        assert_eq!(stored.published_at_ms(), Some(5));
        assert!(stored.to_json().contains("default_claude_max_20x"));
    }

    #[test]
    fn a_rotation_keeps_unknown_fields_and_a_refresh_token_the_provider_kept() {
        let oauth = ClaudeOAuth::from_cli_credentials(CLI_FILE)
            .unwrap()
            .stamped(3, 0);
        let next = oauth.rotated("at-2", None, 9000, None, None, 50);
        assert_eq!(next.access_token(), "at-2");
        assert_eq!(next.refresh_token(), Some("rt-1"));
        assert_eq!(next.expires_at_ms(), Some(9000));
        assert_eq!(next.generation(), 4);
        assert_eq!(next.published_at_ms(), Some(50));
        assert!(next.to_json().contains("subscriptionType"));
        let next = next.rotated("at-3", Some("rt-3"), 10_000, None, None, 60);
        assert_eq!(next.refresh_token(), Some("rt-3"));
    }

    #[test]
    fn a_rotation_keeps_the_sign_in_deadline_unless_the_provider_restates_it() {
        const CLI_WITH_DEADLINE: &str = r#"{"claudeAiOauth":{"accessToken":"at-1","refreshToken":"rt-1","expiresAt":1000,"refreshTokenExpiresAt":1795050241877}}"#;
        let harvested = ClaudeOAuth::from_cli_credentials(CLI_WITH_DEADLINE)
            .unwrap()
            .with_sign_in_expiry_recorded(0);
        let expiry = harvested.sign_in_expiry().unwrap();
        assert_eq!(expiry.expires_at, 1_795_050_241);
        assert_eq!(expiry.source, SignInExpirySource::SignIn);

        let rotated = harvested.rotated("at-2", Some("rt-2"), 9000, None, None, 50_000);
        assert_eq!(rotated.sign_in_expiry(), Some(expiry));

        let restated = rotated.rotated("at-3", Some("rt-3"), 9000, Some(3600), None, 60_000);
        let restated = restated.sign_in_expiry().unwrap();
        assert_eq!(restated.expires_at, 60 + 3600);
        assert_eq!(restated.source, SignInExpirySource::Provider);
    }

    #[test]
    fn a_sign_in_that_recorded_no_deadline_is_assumed_to_last_thirty_days() {
        let harvested = ClaudeOAuth::from_cli_credentials(CLI_FILE)
            .unwrap()
            .with_sign_in_expiry_recorded(1_000);
        let expiry = harvested.sign_in_expiry().unwrap();
        assert_eq!(expiry.source, SignInExpirySource::Inferred);
        assert_eq!(expiry.expires_at, 1 + INFERRED_SIGN_IN_LIFETIME_SECS);
    }

    #[test]
    fn debug_and_the_launch_env_never_show_the_refresh_token() {
        let oauth = ClaudeOAuth::from_cli_credentials(CLI_FILE).unwrap();
        let launch = ClaudeSessionCredential::for_launch(&oauth, std::path::Path::new("/h"));
        assert!(launch.env.contains_value("at-1"));
        assert!(!launch.env.contains_value("rt-1"));
        assert!(launch.env.names().any(|n| n == OAUTH_401_WAIT_ENV));
    }

    #[test]
    fn rejects_what_is_not_a_credential() {
        assert!(ClaudeOAuth::parse("{}").is_err());
        assert!(ClaudeOAuth::parse("[]").is_err());
        assert!(ClaudeOAuth::from_cli_credentials(r#"{"mcpOAuth":{}}"#).is_err());
    }
}
