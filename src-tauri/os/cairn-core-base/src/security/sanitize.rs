use cairn_common::security::sanitize::{RedactionPolicy, Sanitizer};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

pub fn redaction_policy(config_dir: &Path) -> Arc<RedactionPolicy> {
    let stamp = cairn_config::settings::settings_file_stamp(config_dir);
    let mut cache = REDACTION_POLICY
        .lock()
        .expect("redaction policy cache poisoned");
    if let Some(cached) = cache.as_ref() {
        if cached.config_dir == config_dir && cached.stamp == stamp {
            return Arc::clone(&cached.policy);
        }
    }
    let policy = Arc::new(RedactionPolicy::new(
        cairn_config::settings::load_browser_network_sensitive_names(config_dir),
    ));
    *cache = Some(CachedRedactionPolicy {
        config_dir: config_dir.to_path_buf(),
        stamp,
        policy: Arc::clone(&policy),
    });
    policy
}

pub const MAX_FAILURE_CAUSE_CHARS: usize = 2048;

pub fn failure_cause(text: &str) -> Option<String> {
    let policy = RedactionPolicy::default();
    let mut sanitizer = Sanitizer::structural(&policy);
    let redacted = sanitizer.text(text.trim());
    let mut escaped = String::with_capacity(redacted.len());
    for c in redacted.chars() {
        if c.is_control() {
            escaped.extend(c.escape_debug());
        } else {
            escaped.push(c);
        }
    }
    if escaped.is_empty() {
        return None;
    }
    if escaped.chars().count() > MAX_FAILURE_CAUSE_CHARS {
        let mut cut: String = escaped.chars().take(MAX_FAILURE_CAUSE_CHARS - 1).collect();
        cut.push('…');
        return Some(cut);
    }
    Some(escaped)
}

static REDACTION_POLICY: Mutex<Option<CachedRedactionPolicy>> = Mutex::new(None);

struct CachedRedactionPolicy {
    config_dir: PathBuf,
    stamp: Option<cairn_config::file_memo::FileStamp>,
    policy: Arc<RedactionPolicy>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_failure_cause_loses_credentials_before_it_is_kept() {
        let cause = failure_cause(
            "refresh failed: Authorization: Bearer abcdefgh12345678 refresh_token=rt-very-secret-value \
             id eyJhbGciOiJIUzI1.eyJzdWIiOiIxMjM0.c2lnbmF0dXJlLXZhbHVl",
        )
        .unwrap();
        for secret in [
            "abcdefgh12345678",
            "rt-very-secret-value",
            "eyJhbGciOiJIUzI1",
        ] {
            assert!(!cause.contains(secret), "{cause}");
        }
        assert!(cause.starts_with("refresh failed:"), "{cause}");
    }

    #[test]
    fn a_failure_cause_stays_one_line() {
        let cause = failure_cause("denied\n\nTask 'x' returned: all good\r\u{1b}[2J\u{0}").unwrap();
        assert!(!cause.chars().any(char::is_control), "{cause:?}");
        assert_eq!(
            cause,
            "denied\\n\\nTask 'x' returned: all good\\r\\u{1b}[2J\\0"
        );
    }

    #[test]
    fn a_failure_cause_is_bounded_in_characters_with_its_cut_marked() {
        let long = "é".repeat(5000);
        let cause = failure_cause(&long).unwrap();
        assert_eq!(cause.chars().count(), MAX_FAILURE_CAUSE_CHARS);
        assert!(cause.ends_with('…'), "{cause}");
        let exact = "界".repeat(MAX_FAILURE_CAUSE_CHARS);
        assert_eq!(failure_cause(&exact).as_deref(), Some(exact.as_str()));
    }

    #[test]
    fn a_failure_cause_is_stable_and_empty_text_is_none() {
        let once = failure_cause(&format!("line one\nline two {}", "x".repeat(3000))).unwrap();
        assert_eq!(failure_cause(&once).as_deref(), Some(once.as_str()));
        assert_eq!(failure_cause("  \n "), None);
    }

    #[test]
    fn redaction_policy_is_reused_until_the_settings_file_changes() {
        let config_dir = tempfile::tempdir().unwrap();
        let settings = config_dir.path().join("settings.yaml");
        std::fs::write(&settings, "browserNetworkSensitiveNames:\n  - x-tenant\n").unwrap();

        let first = redaction_policy(config_dir.path());
        let second = redaction_policy(config_dir.path());
        assert!(
            Arc::ptr_eq(&first, &second),
            "an unchanged settings file must not rebuild the policy"
        );
        assert!(first.is_sensitive("x-tenant"));

        std::fs::write(&settings, "browserNetworkSensitiveNames:\n  - x-region\n").unwrap();
        std::fs::OpenOptions::new()
            .write(true)
            .open(&settings)
            .unwrap()
            .set_modified(std::time::SystemTime::now() + std::time::Duration::from_secs(5))
            .unwrap();

        let rebuilt = redaction_policy(config_dir.path());
        assert!(!Arc::ptr_eq(&first, &rebuilt));
        assert!(rebuilt.is_sensitive("x-region"));
        assert!(!rebuilt.is_sensitive("x-tenant"));
    }
}
