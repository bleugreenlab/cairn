use serde::{Deserialize, Serialize};

use crate::{ProviderAccount, ProviderAuth};

pub const CLAUDE_REFRESH_EXPIRES_AT_FIELD: &str = "refreshTokenExpiresAt";

pub const CLAUDE_REFRESH_EXPIRY_SOURCE_FIELD: &str = "cairn_refresh_expiry_source";

pub const INFERRED_SIGN_IN_LIFETIME_SECS: i64 = 30 * 24 * 60 * 60;

pub const SIGN_IN_WARNING_SECS: i64 = 3 * 24 * 60 * 60;

pub const SIGN_IN_FINAL_WARNING_SECS: i64 = 24 * 60 * 60;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SignInExpirySource {
    Provider,
    SignIn,
    Inferred,
}

impl SignInExpirySource {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Provider => "provider",
            Self::SignIn => "sign_in",
            Self::Inferred => "inferred",
        }
    }

    fn parse(value: &str) -> Option<Self> {
        match value {
            "provider" => Some(Self::Provider),
            "sign_in" => Some(Self::SignIn),
            "inferred" => Some(Self::Inferred),
            _ => None,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum SignInStage {
    Current,
    Expiring,
    ExpiringSoon,
    Lapsed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SignInExpiry {
    pub expires_at: i64,
    pub source: SignInExpirySource,
}

impl SignInExpiry {
    pub fn from_claude_oauth(json: &str) -> Option<Self> {
        match serde_json::from_str(json).ok()? {
            serde_json::Value::Object(object) => Self::from_claude_object(&object),
            _ => None,
        }
    }

    pub fn from_claude_object(object: &serde_json::Map<String, serde_json::Value>) -> Option<Self> {
        let expires_at_ms = object.get(CLAUDE_REFRESH_EXPIRES_AT_FIELD)?.as_i64()?;
        let source = object
            .get(CLAUDE_REFRESH_EXPIRY_SOURCE_FIELD)
            .and_then(serde_json::Value::as_str)
            .and_then(SignInExpirySource::parse)
            .unwrap_or(SignInExpirySource::SignIn);
        Some(Self {
            expires_at: expires_at_ms.div_euclid(1000),
            source,
        })
    }

    pub fn stage(&self, now: i64) -> SignInStage {
        let left = self.expires_at - now;
        if left <= 0 {
            SignInStage::Lapsed
        } else if left <= SIGN_IN_FINAL_WARNING_SECS {
            SignInStage::ExpiringSoon
        } else if left <= SIGN_IN_WARNING_SECS {
            SignInStage::Expiring
        } else {
            SignInStage::Current
        }
    }

    pub fn is_lapsed(&self, now: i64) -> bool {
        self.stage(now) == SignInStage::Lapsed
    }

    pub fn describe_lapse(&self, signed_in_as: &str) -> String {
        format!(
            "its sign-in expired at {}. Reconnect {signed_in_as} from Settings → Providers",
            utc(self.expires_at)
        )
    }

    pub fn next_stage_at(&self, now: i64) -> Option<i64> {
        [
            self.expires_at - SIGN_IN_WARNING_SECS,
            self.expires_at - SIGN_IN_FINAL_WARNING_SECS,
            self.expires_at,
        ]
        .into_iter()
        .find(|at| *at > now)
    }
}

pub fn utc(unix_seconds: i64) -> String {
    chrono::DateTime::from_timestamp(unix_seconds, 0)
        .map(|at| at.format("%Y-%m-%d %H:%M UTC").to_string())
        .unwrap_or_else(|| unix_seconds.to_string())
}

impl ProviderAccount {
    pub fn sign_in_expiry(&self) -> Option<SignInExpiry> {
        match &self.auth {
            ProviderAuth::ClaudeProfile { oauth: Some(json) } => {
                SignInExpiry::from_claude_oauth(json)
            }
            _ => None,
        }
    }

    pub fn reconnect_advice(&self) -> Option<&'static str> {
        (matches!(self.auth, ProviderAuth::AgyProfile { .. })
            && cairn_common::paths::agy_profile_has_login_named_keychain(&self.id))
        .then_some("Reconnect this account before you update macOS. It works now, but macOS versions after 26.4 will not open its keychain.")
    }

    pub fn sign_in_lapsed(&self, now: i64) -> bool {
        self.sign_in_expiry()
            .is_some_and(|expiry| expiry.is_lapsed(now))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const DAY: i64 = 24 * 60 * 60;

    fn expiry(json: serde_json::Value) -> Option<SignInExpiry> {
        SignInExpiry::from_claude_oauth(&json.to_string())
    }

    #[test]
    fn reads_the_cli_deadline_and_who_declared_it() {
        let declared = expiry(serde_json::json!({
            "accessToken": "at",
            CLAUDE_REFRESH_EXPIRES_AT_FIELD: 1_795_050_241_877_i64,
            CLAUDE_REFRESH_EXPIRY_SOURCE_FIELD: "provider",
        }))
        .unwrap();
        assert_eq!(declared.source, SignInExpirySource::Provider);

        let harvested = expiry(serde_json::json!({
            "accessToken": "at",
            CLAUDE_REFRESH_EXPIRES_AT_FIELD: 5_000_i64,
        }))
        .unwrap();
        assert_eq!(harvested.source, SignInExpirySource::SignIn);

        assert!(expiry(serde_json::json!({"accessToken": "at"})).is_none());
    }

    #[test]
    fn stages_step_at_three_days_one_day_and_the_deadline() {
        let expiry = SignInExpiry {
            expires_at: 10 * DAY,
            source: SignInExpirySource::SignIn,
        };
        assert_eq!(expiry.stage(6 * DAY), SignInStage::Current);
        assert_eq!(expiry.next_stage_at(6 * DAY), Some(7 * DAY));
        assert_eq!(expiry.stage(7 * DAY), SignInStage::Expiring);
        assert_eq!(expiry.next_stage_at(7 * DAY), Some(9 * DAY));
        assert_eq!(expiry.stage(9 * DAY), SignInStage::ExpiringSoon);
        assert_eq!(expiry.stage(10 * DAY), SignInStage::Lapsed);
        assert_eq!(expiry.next_stage_at(10 * DAY), None);
    }
}
