use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum ProviderRefusal {
    Quota { resets_at: Option<String> },
    AuthenticationRequired,
}

const AUTHENTICATION: [&str; 13] = [
    "authentication required",
    "authentication failed",
    "unauthenticated",
    "not authenticated",
    "not signed in",
    "not logged in",
    "please sign in",
    "please log in",
    "sign in again",
    "log in again",
    "login required",
    "reauthenticate",
    "re-authenticate",
];

const QUOTA: [&str; 9] = [
    "resource_exhausted",
    "resource exhausted",
    "quota",
    "rate limit",
    "rate-limit",
    "ratelimit",
    "too many requests",
    "usage limit",
    "429",
];

// WHY: callers pass only agy's own error text, because tool output can quote
// anything and must never be classified as an account state.
pub fn classify_refusal(text: &str) -> Option<ProviderRefusal> {
    let lower = text.to_ascii_lowercase();
    if AUTHENTICATION.iter().any(|phrase| lower.contains(phrase)) {
        return Some(ProviderRefusal::AuthenticationRequired);
    }
    if QUOTA.iter().any(|phrase| lower.contains(phrase)) {
        return Some(ProviderRefusal::Quota {
            resets_at: reported_reset(text),
        });
    }
    None
}

fn reported_reset(text: &str) -> Option<String> {
    text.split(|c: char| c.is_whitespace() || matches!(c, '"' | '\'' | '(' | ')' | ',' | ';'))
        .map(|token| token.trim_end_matches('.'))
        .find(|token| is_rfc3339_date_time(token))
        .map(str::to_string)
}

fn is_rfc3339_date_time(token: &str) -> bool {
    let bytes = token.as_bytes();
    let digits = |range: std::ops::Range<usize>| {
        bytes
            .get(range)
            .is_some_and(|part| part.iter().all(u8::is_ascii_digit))
    };
    let at = |index: usize, expected: &[u8]| {
        bytes.get(index).is_some_and(|byte| expected.contains(byte))
    };
    let zoned = token.ends_with('Z')
        || token.ends_with('z')
        || token
            .get(19..)
            .is_some_and(|rest| rest.contains('+') || rest.contains('-'));
    digits(0..4)
        && at(4, b"-")
        && digits(5..7)
        && at(7, b"-")
        && digits(8..10)
        && at(10, b"Tt")
        && digits(11..13)
        && at(13, b":")
        && digits(14..16)
        && at(16, b":")
        && digits(17..19)
        && zoned
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_signed_out_cli_reads_as_authentication_required() {
        for text in [
            "authentication failed or timed out",
            "Authentication required",
            "Authentication required. Run `agy` to sign in.",
            "rpc error: code = Unauthenticated desc = request had invalid credentials",
            "You are not signed in",
            "Please log in again to continue",
        ] {
            assert_eq!(
                classify_refusal(text),
                Some(ProviderRefusal::AuthenticationRequired),
                "{text}"
            );
        }
    }

    #[test]
    fn a_quota_keeps_only_the_reset_agy_printed() {
        assert_eq!(
            classify_refusal(
                "RESOURCE_EXHAUSTED: Gemini quota exceeded; resets at 2026-12-08T19:53:36Z."
            ),
            Some(ProviderRefusal::Quota {
                resets_at: Some("2026-12-08T19:53:36Z".to_string())
            })
        );
        assert_eq!(
            classify_refusal("rate limit reached (reset 2026-12-02T05:53:36-08:00)"),
            Some(ProviderRefusal::Quota {
                resets_at: Some("2026-12-02T05:53:36-08:00".to_string())
            })
        );
        for text in [
            "Usage limit reached, resets at 5pm",
            "429 Too Many Requests until 2026-12-08T19:53:36",
        ] {
            assert_eq!(
                classify_refusal(text),
                Some(ProviderRefusal::Quota { resets_at: None }),
                "{text}"
            );
        }
    }

    #[test]
    fn authentication_outranks_quota() {
        assert_eq!(
            classify_refusal("quota unavailable: unauthenticated"),
            Some(ProviderRefusal::AuthenticationRequired)
        );
    }

    #[test]
    fn an_ordinary_failure_is_no_refusal() {
        for text in [
            "model returned an empty response",
            "context deadline exceeded",
            "",
        ] {
            assert_eq!(classify_refusal(text), None, "{text}");
        }
    }
}
