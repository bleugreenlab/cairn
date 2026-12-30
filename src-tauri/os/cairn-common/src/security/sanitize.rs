use std::borrow::Cow;
use std::collections::HashSet;
use std::sync::{Arc, LazyLock};

use regex::Regex;
use serde_json::Value;

use super::registry::{registry, Detections, RegistrySnapshot};
use super::REDACTED;

const BUILTIN_SENSITIVE_NAMES: &[&str] = &[
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "api-key",
    "apikey",
    "api_key",
    "x-api-key",
    "password",
    "passwd",
    "secret",
    "client-secret",
    "client_secret",
    "session",
    "session-id",
    "session_id",
    "access-token",
    "access_token",
    "refresh-token",
    "refresh_token",
    "id-token",
    "id_token",
    "token",
];

#[derive(Debug, Clone)]
pub struct RedactionPolicy {
    sensitive_names: HashSet<String>,
}

impl Default for RedactionPolicy {
    fn default() -> Self {
        Self::new(std::iter::empty())
    }
}

impl RedactionPolicy {
    pub fn new(extra_names: impl IntoIterator<Item = String>) -> Self {
        let mut sensitive_names = BUILTIN_SENSITIVE_NAMES
            .iter()
            .map(|name| normalize_name(name))
            .collect::<HashSet<_>>();
        sensitive_names.extend(extra_names.into_iter().map(|name| normalize_name(&name)));
        Self { sensitive_names }
    }

    pub fn is_sensitive(&self, name: &str) -> bool {
        let normalized = normalize_name(name);
        self.sensitive_names.contains(&normalized)
            || normalized.ends_with("token")
            || normalized.ends_with("secret")
            || normalized.ends_with("password")
            || normalized.ends_with("sessionid")
            || normalized.ends_with("apikey")
    }
}

fn normalize_name(name: &str) -> String {
    name.chars()
        .filter(|ch| ch.is_ascii_alphanumeric())
        .flat_map(char::to_lowercase)
        .collect()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SanitizeMode {
    ExactOnly,
    ExactAndStructural,
}

// WHY: The registry snapshot is taken once, so a whole record is sanitized against one consistent
// set even while another thread registers or releases one.
pub struct Sanitizer<'a> {
    snapshot: Arc<RegistrySnapshot>,
    policy: Option<&'a RedactionPolicy>,
    found: Detections,
}

impl Sanitizer<'static> {
    pub fn exact() -> Self {
        Self {
            snapshot: registry().snapshot(),
            policy: None,
            found: Detections::new(),
        }
    }
}

impl<'a> Sanitizer<'a> {
    pub fn structural(policy: &'a RedactionPolicy) -> Self {
        Self {
            snapshot: registry().snapshot(),
            policy: Some(policy),
            found: Detections::new(),
        }
    }

    pub fn with_snapshot(
        snapshot: Arc<RegistrySnapshot>,
        policy: Option<&'a RedactionPolicy>,
    ) -> Self {
        Self {
            snapshot,
            policy,
            found: Detections::new(),
        }
    }

    pub fn mode(&self) -> SanitizeMode {
        match self.policy {
            Some(_) => SanitizeMode::ExactAndStructural,
            None => SanitizeMode::ExactOnly,
        }
    }

    pub fn is_noop(&self) -> bool {
        self.policy.is_none() && self.snapshot.is_empty()
    }

    pub fn shadow(&self) -> Sanitizer<'a> {
        Self {
            snapshot: self.snapshot.clone(),
            policy: self.policy,
            found: Detections::new(),
        }
    }

    pub fn detections(&self) -> &Detections {
        &self.found
    }

    pub fn into_detections(self) -> Detections {
        self.found
    }

    pub fn text<'t>(&mut self, text: &'t str) -> Cow<'t, str> {
        let base = self.exact_text(text);
        if self.policy.is_none() {
            return base;
        }
        match redact_unstructured(&base, &mut self.found) {
            Some(redacted) => Cow::Owned(redacted),
            None => base,
        }
    }

    // WHY: Structural heuristics would corrupt an already-structured value, notably a rendered URL
    // whose `token=` query the assignment heuristic would collapse after its pairs were already
    // handled.
    fn exact_text<'t>(&mut self, text: &'t str) -> Cow<'t, str> {
        self.snapshot
            .scrub_str(text, &mut self.found)
            .map(Cow::Owned)
            .unwrap_or(Cow::Borrowed(text))
    }

    pub fn text_in_place(&mut self, text: &mut String) {
        if let Cow::Owned(replaced) = self.text(text.as_str()) {
            *text = replaced;
        }
    }

    pub fn opt_text_in_place(&mut self, text: &mut Option<String>) {
        if let Some(text) = text.as_mut() {
            self.text_in_place(text);
        }
    }

    // WHY: Object keys are inspected only in structural mode: redacting by key name is exactly the
    // heuristic that must not fire on the agent's own content.
    pub fn json(&mut self, value: &mut Value) {
        match value {
            Value::Object(map) => {
                for (key, child) in map.iter_mut() {
                    if self
                        .policy
                        .is_some_and(|policy| policy.is_sensitive(key.as_str()))
                    {
                        self.found.record_structural();
                        *child = Value::String(REDACTED.to_string());
                    } else {
                        self.json(child);
                    }
                }
            }
            Value::Array(values) => values.iter_mut().for_each(|value| self.json(value)),
            Value::String(text) => self.text_in_place(text),
            _ => {}
        }
    }

    // WHY: A URL that will not parse is sanitized as text rather than passed through, so a
    // malformed credential-bearing string is not a bypass.
    pub fn url(&mut self, raw: &str) -> String {
        let Ok(mut url) = url::Url::parse(raw) else {
            return self.text(raw).into_owned();
        };
        let structural = self.policy.is_some();
        if structural {
            if !url.username().is_empty() {
                self.found.record_structural();
                let _ = url.set_username(REDACTED);
            }
            if url.password().is_some() {
                self.found.record_structural();
                let _ = url.set_password(Some(REDACTED));
            }
            // WHY: URL fragments are client-only and frequently carry OAuth credentials. They are
            // not required to identify the request.
            url.set_fragment(None);
        }
        let pairs = url
            .query_pairs()
            .map(|(name, value)| {
                let value = if self
                    .policy
                    .is_some_and(|policy| policy.is_sensitive(name.as_ref()))
                {
                    self.found.record_structural();
                    REDACTED.to_string()
                } else {
                    self.text(value.as_ref()).into_owned()
                };
                (name.into_owned(), value)
            })
            .collect::<Vec<_>>();
        url.set_query(None);
        if !pairs.is_empty() {
            url.query_pairs_mut().extend_pairs(pairs);
        }
        let rendered = url.to_string();
        // WHY: The host and path can still literally contain a registered credential. Exact-only:
        // the query was already handled pair by pair, and the structural heuristics over the
        // assembled string would swallow the whole query.
        self.exact_text(&rendered).into_owned()
    }

    pub fn headers(&mut self, headers: &[(String, String)]) -> Vec<(String, String)> {
        headers
            .iter()
            .take(MAX_HEADERS)
            .map(|(name, value)| {
                let clean_name = name.chars().take(MAX_HEADER_NAME_CHARS).collect::<String>();
                let clean_value = if self
                    .policy
                    .is_some_and(|policy| policy.is_sensitive(name.as_str()))
                {
                    self.found.record_structural();
                    REDACTED.to_string()
                } else {
                    let mut value = self.text(value.as_str()).into_owned();
                    truncate_string(&mut value, MAX_HEADER_VALUE_CHARS);
                    value
                };
                (clean_name, clean_value)
            })
            .collect()
    }
}

const MAX_HEADERS: usize = 128;
const MAX_HEADER_NAME_CHARS: usize = 256;
const MAX_HEADER_VALUE_CHARS: usize = 8192;

fn redact_unstructured(text: &str, found: &mut Detections) -> Option<String> {
    static BEARER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/=-]{8,}").expect("valid regex")
    });
    static JWT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"\beyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\b")
            .expect("valid regex")
    });
    static ASSIGNMENT: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(
            r"(?i)\b(token|secret|password|api[_-]?key|access[_-]?token|refresh[_-]?token)\s*[:=]\s*[^\s,;&]+",
        )
        .expect("valid regex")
    });

    let mut changed = false;
    let mut out = Cow::Borrowed(text);
    for pattern in [&*BEARER, &*JWT, &*ASSIGNMENT] {
        if !pattern.is_match(&out) {
            continue;
        }
        changed = true;
        found.record_structural();
        out = Cow::Owned(pattern.replace_all(&out, REDACTED).into_owned());
    }
    changed.then(|| out.into_owned())
}

pub const MAX_FAILURE_TEXT_CHARS: usize = 300;

const REMOVED: &str = "[removed]";
const LINK_REMOVED: &str = "[link removed]";
const EMAIL_REMOVED: &str = "[email removed]";

// WHY: a control string (OSC, DCS and kin) stops at the end of its line even when unterminated, so
// a truncated one cannot take the rest of the text with it.
pub fn strip_terminal_sequences(text: &str) -> Cow<'_, str> {
    static TERMINAL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"(?:\x1b[\]PX^_]|[\u{90}\u{98}\u{9d}-\u{9f}])[^\x07\x1b\u{9c}\r\n]*(?:\x07|\x1b\\|\u{9c})?",
            r"|(?:\x1b\[|\u{9b})[0-?]*[ -/]*[@-~]?",
            r"|\x1b[ -/]*[0-~]?",
        ))
        .expect("valid regex")
    });
    TERMINAL.replace_all(text, "")
}

// WHY: the result may be kept in a row that can never be edited or deleted, so a string that only
// looks like a credential is dropped too.
pub fn clean_failure_text(text: &str) -> String {
    clean_failure_text_with(
        text,
        &mut Sanitizer::structural(&RedactionPolicy::default()),
    )
}

fn clean_failure_text_with(text: &str, sanitizer: &mut Sanitizer<'_>) -> String {
    static INVISIBLE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"[\u{200b}-\u{200f}\u{202a}-\u{202e}\u{2060}-\u{2069}\u{feff}]")
            .expect("valid regex")
    });
    static LINK: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"(?i)\b[a-z][a-z0-9+.-]*://\S+|[^\s?]*\?[^\s=]+=\S*").expect("valid regex")
    });
    static EMAIL: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"[\w.!#$%&'*+/=?^`{|}~-]+@[\w-]+(?:\.[\w-]+)+").expect("valid regex")
    });
    static CODE: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r#"(?i)\b(code|state|verifier|challenge)(\s*[=:]\s*["']?)([^\s"',;&]+)"#)
            .expect("valid regex")
    });
    static RUN: LazyLock<Regex> =
        LazyLock::new(|| Regex::new(r"[A-Za-z0-9_\-+/=.~#%]+").expect("valid regex"));

    let text = strip_terminal_sequences(text);
    let text = INVISIBLE.replace_all(&text, "");
    let line = text
        .split(|ch: char| ch.is_whitespace() || ch.is_control())
        .filter(|word| !word.is_empty())
        .collect::<Vec<_>>()
        .join(" ");
    let line = sanitizer.text(&line);
    let line = LINK.replace_all(&line, LINK_REMOVED);
    let line = EMAIL.replace_all(&line, EMAIL_REMOVED);
    let line = CODE.replace_all(&line, |found: &regex::Captures<'_>| {
        if looks_like_a_code(&found[3]) {
            format!("{}{}{REMOVED}", &found[1], &found[2])
        } else {
            found[0].to_string()
        }
    });
    let mut line = RUN
        .replace_all(&line, |found: &regex::Captures<'_>| {
            remove_token_like(&found[0])
        })
        .into_owned();
    if line.chars().count() > MAX_FAILURE_TEXT_CHARS {
        truncate_string(&mut line, MAX_FAILURE_TEXT_CHARS - 1);
        line.push('…');
    }
    if line.is_empty() {
        "No reason was given.".to_string()
    } else {
        line
    }
}

fn looks_like_a_code(value: &str) -> bool {
    let digits = value.chars().filter(char::is_ascii_digit).count();
    value.contains('#') || digits >= 6 || (digits > 0 && value.chars().any(char::is_alphabetic))
}

fn token_like(run: &str) -> bool {
    let has = |test: fn(&char) -> bool| run.chars().any(|ch| test(&ch));
    run.len() >= 40
        || (run.len() >= 8 && run.contains('#'))
        || (run.len() >= 20 && has(char::is_ascii_digit) && has(char::is_ascii_alphabetic))
}

fn mixed_like_a_token(part: &str) -> bool {
    part.len() >= 6
        && part.chars().any(|ch| ch.is_ascii_digit())
        && part.chars().any(|ch| ch.is_ascii_lowercase())
        && part.chars().any(|ch| ch.is_ascii_uppercase())
}

// WHY: a file path is judged one component at a time, so an ordinary long path survives while a
// token with slashes in it does not. A path with a space in it reaches here in pieces, and only
// the first starts with a slash.
fn remove_token_like(run: &str) -> String {
    if run.starts_with('/') || run.starts_with("~/") {
        return run
            .split('/')
            .map(|part| if token_like(part) { REMOVED } else { part })
            .collect::<Vec<_>>()
            .join("/");
    }
    let removed = if run.contains('/') {
        run.split('/')
            .any(|part| token_like(part) || mixed_like_a_token(part))
    } else {
        token_like(run)
    };
    if removed {
        REMOVED.to_string()
    } else {
        run.to_string()
    }
}

// WHY: Callers bound only after sanitizing; truncating first would leave a partial credential in
// the kept prefix and hide the rest from the scrubber.
pub fn truncate_string(value: &mut String, max_chars: usize) {
    if value.chars().count() > max_chars {
        *value = value.chars().take(max_chars).collect();
    }
}

pub fn truncate_utf8(value: &mut String, max_bytes: usize) {
    if value.len() <= max_bytes {
        return;
    }
    let mut end = max_bytes;
    while !value.is_char_boundary(end) {
        end -= 1;
    }
    value.truncate(end);
}

pub fn structural_text(text: &str) -> String {
    let policy = RedactionPolicy::default();
    Sanitizer::structural(&policy).text(text).into_owned()
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::security::registry::SecretRegistry;
    use crate::security::secret::{SecretCategory, SecretId, SecretMaterial};

    const SECRET: &str = "sk-live-Qa9Zm2Xp7Lr4";

    fn with_secret() -> SecretRegistry {
        let registry = SecretRegistry::new();
        registry
            .register(
                SecretId::new("test"),
                SecretCategory::CallbackCredential,
                "unit test",
                SecretMaterial::from_string(SECRET.to_string()),
            )
            .expect("registerable")
            .retain_for_process();
        registry
    }

    fn exact(registry: &SecretRegistry) -> Sanitizer<'static> {
        Sanitizer::with_snapshot(registry.snapshot(), None)
    }

    #[test]
    fn exact_mode_leaves_ordinary_content_alone() {
        let registry = with_secret();
        let mut sanitizer = exact(&registry);
        let text = "api_key: ${LINEAR_KEY}\nBearer abcdefghijkl";
        assert_eq!(sanitizer.text(text), Cow::Borrowed(text));
        assert!(sanitizer.detections().is_empty());
    }

    #[test]
    fn structural_mode_redacts_shapes_and_sensitive_names() {
        let registry = with_secret();
        let policy = RedactionPolicy::default();
        let mut sanitizer = Sanitizer::with_snapshot(registry.snapshot(), Some(&policy));
        assert_eq!(
            sanitizer.text("Authorization: Bearer abcdefghijklmnop"),
            "Authorization: [REDACTED]"
        );
        let mut value = serde_json::json!({"nested": {"PaSsWoRd": "raw"}, "safe": "ok"});
        sanitizer.json(&mut value);
        assert_eq!(value["nested"]["PaSsWoRd"], serde_json::json!(REDACTED));
        assert_eq!(value["safe"], serde_json::json!("ok"));
    }

    #[test]
    fn exact_values_are_removed_from_every_json_position() {
        let registry = with_secret();
        let mut sanitizer = exact(&registry);
        let mut value = serde_json::json!({
            "plain": SECRET,
            "nested": [{"deep": format!("prefix {SECRET} suffix")}],
            "unrelated": "9f1c2b8e4d6a0f3b5c7e9a1d2f4b6c8e",
        });
        sanitizer.json(&mut value);
        let rendered = serde_json::to_string(&value).unwrap();
        assert!(!rendered.contains(SECRET));
        assert!(rendered.contains("9f1c2b8e4d6a0f3b5c7e9a1d2f4b6c8e"));
        assert!(sanitizer.detections().has_exact());
    }

    #[test]
    fn terminal_sequences_go_and_everything_else_stays() {
        for (raw, shown) in [
            ("\u{1b}[31mFA\u{1b}[1;38;5;9mIL\u{1b}[0m", "FAIL"),
            (
                "\u{1b}]8;;https://x.example\u{7}link\u{1b}]8;;\u{1b}\\ end",
                "link end",
            ),
            ("\u{1b}(Bplain\u{1b}7\u{1b}=", "plain"),
            ("\u{9b}31mred", "red"),
            ("\u{1b}Pq payload\u{1b}\\after", "after"),
            ("\u{1b}]0;cut\r\nnext\n", "\r\nnext\n"),
            ("\u{1b}\nnext\u{1b}", "\nnext"),
            ("\u{1b}[\nnext", "\nnext"),
            ("a [31m b\tc  \r\n\n", "a [31m b\tc  \r\n\n"),
        ] {
            assert_eq!(strip_terminal_sequences(raw), shown, "{raw:?}");
        }
    }

    #[test]
    fn failure_text_keeps_the_reason() {
        for reason in [
            "Could not unlock the Antigravity Keychain (OSStatus -25293)",
            "Another Antigravity account operation is in progress",
            "Invalid code. Please make sure the full code was copied.",
            "Codex login failed: access denied (status code: 403)",
            "Failed to read Codex auth.json: No such file or directory (os error 2)",
            "Failed to spawn Claude login: /Users/someone/Library/Application Support/Cairn/tools/claude/2.1.204/claude: Permission denied (os error 13)",
        ] {
            assert_eq!(clean_failure_text(reason), reason);
        }
        assert_eq!(
            clean_failure_text(
                "Sign in as owner@example.test; a different Antigravity identity was not accepted"
            ),
            "Sign in as [email removed]; a different Antigravity identity was not accepted"
        );
        assert_eq!(clean_failure_text(" \n\t"), "No reason was given.");
    }

    #[test]
    fn failure_text_drops_credentials_links_and_terminal_codes() {
        let registry = with_secret();
        let policy = RedactionPolicy::default();
        let clean = |text: &str| {
            clean_failure_text_with(
                text,
                &mut Sanitizer::with_snapshot(registry.snapshot(), Some(&policy)),
            )
        };
        for (text, planted) in [
            (
                "login failed: \u{1b}[31msk-live-\u{1b}[0mQa9Zm2Xp7Lr4 refused",
                SECRET,
            ),
            (
                "open https://claude.example/oauth?code=true&state=abcXYZ now",
                "abcXYZ",
            ),
            ("callback localhost:5123/cb?code=short1 failed", "short1"),
            ("open cairn://settings/accounts first", "cairn://"),
            ("rejected abc123DEF#state9 as malformed", "abc123DEF"),
            ("code: 4XY7Q2 was refused", "4XY7Q2"),
            ("grant 4/0AVMBsJiQh7Zk2LmNpQrStUvWx was refused", "0AVMBsJi"),
            ("grant aB3/xY9kQ2/pL0/mN4vR8 refused", "xY9kQ2"),
            ("api_key=rt-9 expired", "rt-9"),
            (
                "\u{1b}]8;;https://x.example/\u{7}link\u{1b}]8;;\u{7}",
                "x.example",
            ),
            ("not owner@example.test", "owner@"),
        ] {
            let cleaned = clean(text);
            assert!(!cleaned.contains(planted), "{text:?} became {cleaned:?}");
            assert!(!cleaned.contains('\u{1b}'), "{cleaned:?}");
        }
        for text in [
            "failed \u{1b}]0;title\nsk-live-Qa9Zm2Xp7Lr4 refused",
            "failed \u{1b}]8;;https://x.example/?code=abc\nsk-live-Qa9Zm2Xp7Lr4 refused",
            "failed \u{1b}]0;\u{1b}\nsk-live-Qa9Zm2Xp7Lr4 refused\u{1b}",
        ] {
            let cleaned = clean(text);
            assert!(cleaned.starts_with("failed "), "{cleaned:?}");
            assert!(cleaned.ends_with(" refused"), "{cleaned:?}");
            assert!(!cleaned.contains(SECRET), "{cleaned:?}");
            assert!(!cleaned.contains("x.example"), "{cleaned:?}");
            assert!(!cleaned.contains(char::is_control), "{cleaned:?}");
        }
        let long = clean(&"no luck ".repeat(100));
        assert_eq!(long.chars().count(), MAX_FAILURE_TEXT_CHARS);
    }

    #[test]
    fn urls_lose_userinfo_fragments_and_registered_values() {
        let registry = with_secret();
        let policy = RedactionPolicy::default();
        let mut sanitizer = Sanitizer::with_snapshot(registry.snapshot(), Some(&policy));
        let sanitized =
            sanitizer.url("https://user:password@example.test/path?safe=yes#access_token=frag");
        assert!(!sanitized.contains("user"));
        assert!(!sanitized.contains("password"));
        assert!(!sanitized.contains("frag"));
        assert!(!sanitized.contains('#'));
        assert!(sanitized.contains("safe=yes"));
    }

    #[test]
    fn false_positive_guards_hold_for_hashes_signatures_and_ids() {
        let registry = SecretRegistry::new();
        let policy = RedactionPolicy::default();
        let mut sanitizer = Sanitizer::with_snapshot(registry.snapshot(), Some(&policy));
        for value in [
            "c3ab8ff13720e8ad9047dd39466b3c8974e592c2fa383d4a3960714caef0c4f2",
            "f7d6a7a84a958f847a91f491cdb9908192b9a338",
            "MEUCIQDx9k2mQpS1w7Yq3nJ5rTt8vHb0aWcZgLkM2NpQeRfAiEA",
            "01J8ZK5T7X9WQ2N4M6P8R0S2T4",
            "the quick brown fox jumps over the lazy dog",
        ] {
            assert_eq!(sanitizer.text(value), Cow::Borrowed(value), "{value}");
        }
    }
}
