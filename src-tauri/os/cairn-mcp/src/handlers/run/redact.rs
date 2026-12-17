pub fn redact_command(command: &str) -> String {
    use regex::Regex;
    use std::sync::LazyLock;

    static PATTERNS: LazyLock<Vec<Regex>> = LazyLock::new(|| {
        vec![
            Regex::new(r#"(?i)(Bearer\s+)[^\s'"]+"#).unwrap(),
            Regex::new(r"\bsk[-_][a-zA-Z0-9._-]{8,}\b").unwrap(),
            Regex::new(r"(?i)(export\s+[A-Z_]*(?:KEY|SECRET|TOKEN|PASSWORD)\s*=)\S+").unwrap(),
            Regex::new(r"(?i)(--password[= ])\S+").unwrap(),
        ]
    });

    let mut result = command.to_string();
    for pattern in PATTERNS.iter() {
        result = pattern
            .replace_all(&result, |caps: &regex::Captures| {
                if let Some(prefix) = caps.get(1) {
                    format!("{}[REDACTED]", prefix.as_str())
                } else {
                    "[REDACTED]".to_string()
                }
            })
            .to_string();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_redact_bearer_token() {
        assert_eq!(
            redact_command(r#"curl -H "Authorization: Bearer sk-abc123xyz""#),
            r#"curl -H "Authorization: Bearer [REDACTED]""#
        );
    }

    #[test]
    fn test_redact_bearer_case_insensitive() {
        assert_eq!(
            redact_command("curl -H 'bearer eyJhbGciOiJI.long.token'"),
            "curl -H 'bearer [REDACTED]'"
        );
    }

    #[test]
    fn test_redact_api_key_pattern() {
        assert_eq!(
            redact_command("echo sk-proj-abcdefghij123456"),
            "echo [REDACTED]"
        );
        assert_eq!(
            redact_command("echo sk_live_abcdefghij123456"),
            "echo [REDACTED]"
        );
    }

    #[test]
    fn test_redact_export_secret_vars() {
        assert_eq!(
            redact_command("export API_KEY=supersecret123"),
            "export API_KEY=[REDACTED]"
        );
        assert_eq!(
            redact_command("export OPENAI_SECRET=sk-abc123456789"),
            "export OPENAI_SECRET=[REDACTED]"
        );
        assert_eq!(
            redact_command("export AUTH_TOKEN=eyJhbGciOiJI"),
            "export AUTH_TOKEN=[REDACTED]"
        );
        assert_eq!(
            redact_command("export DB_PASSWORD=hunter2"),
            "export DB_PASSWORD=[REDACTED]"
        );
    }

    #[test]
    fn test_redact_password_flag() {
        assert_eq!(
            redact_command("mysql --password=secret123 -u root"),
            "mysql --password=[REDACTED] -u root"
        );
        assert_eq!(
            redact_command("mysql --password secret123 -u root"),
            "mysql --password [REDACTED] -u root"
        );
    }
}
