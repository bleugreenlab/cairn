use crate::main_bouts::truncate;
use regex::Regex;
use sha2::{Digest, Sha256};
use std::sync::LazyLock;

#[doc(hidden)]
pub fn digest(parts: &[&str]) -> String {
    let mut hash = Sha256::new();
    for part in parts {
        hash.update((part.len() as u64).to_le_bytes());
        hash.update(part.as_bytes());
    }
    format!("v1:{:x}", hash.finalize())
}

#[doc(hidden)]
pub fn assertion_signature(excerpt: &str) -> String {
    static HARNESS: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(concat!(
            r"^(?:test \S+ has been running for over \d+ seconds$",
            r"|note: run with `RUST_BACKTRACE=",
            r"|note: Some details are omitted, run with `RUST_BACKTRACE=",
            r"|(?:TRY \d+ )?(?:START|SLOW|TERMINATING|SIGTERM|SIGKILL|SIGSEGV|SIGABRT|LEAK|PASS|FAIL|TIMEOUT|RETRY)\s+\[",
            r"|-{3} (?:TRY \d+ )?STD(?:OUT|ERR):)",
        ))
        .expect("valid test harness line regex")
    });
    static PANIC_HEADER: LazyLock<Regex> = LazyLock::new(|| {
        Regex::new(r"^thread '[^']*'(?: \(\d+\))? panicked at (?:\S+?(?::\d+){1,2}:)?\s*")
            .expect("valid panic header regex")
    });
    static NONCES: LazyLock<[(Regex, &str); 9]> = LazyLock::new(|| {
        let nonce = |pattern: &str| Regex::new(pattern).expect("valid run nonce regex");
        [
            (
                nonce(concat!(
                    r#"(?:/private)?/(?:tmp|var/folders)/[^\s"'`,;()\[\]{}<>]*"#,
                    r#"|[A-Za-z]:\\[^\s"'`,;()\[\]{}<>]*\\Temp\\[^\s"'`,;()\[\]{}<>]*"#,
                    r"|\.tmp[0-9A-Za-z]{6}",
                )),
                "<tmp>",
            ),
            (
                nonce(
                    r"\b[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}\b",
                ),
                "<id>",
            ),
            (nonce(r"\b0x[0-9a-fA-F]{8,}\b"), "<addr>"),
            (nonce(r"\b[0-9a-fA-F]{12,}\b"), "<id>"),
            // WHY: A ten-digit Windows status code such as 2147500037 is not a Unix timestamp.
            (nonce(r"\b1\d{9}(?:\d{3}|\d{6}|\d{9})?\b"), "<unix-time>"),
            (
                nonce(r"\b(pid|tid|PID|TID)([\s:=#]*)\d+\b"),
                "${1}${2}<pid>",
            ),
            (nonce(r"\bThreadId\(\d+\)"), "ThreadId(<tid>)"),
            (nonce(r"(\bthread '[^']*') \(\d+\)"), "${1} (<tid>)"),
            (
                nonce(r"(127\.0\.0\.1|0\.0\.0\.0|localhost|\[::1\]):\d+\b"),
                "${1}:<port>",
            ),
        ]
    });
    let mut signature = excerpt
        .lines()
        .map(str::trim)
        .filter(|line| !HARNESS.is_match(line))
        .map(|line| PANIC_HEADER.replace(line, ""))
        .filter(|line| !line.trim().is_empty())
        .map(|line| line.trim().to_string())
        .collect::<Vec<_>>()
        .join("\n");
    for (pattern, placeholder) in NONCES.iter() {
        signature = pattern.replace_all(&signature, *placeholder).into_owned();
    }
    let mut lines = signature.lines();
    let Some(header) = lines.next() else {
        return signature;
    };
    if comparison_assertion(header) {
        let mut parts = vec![truncate(header, 200)];
        for label in ["left:", "right:"] {
            // WHY: Nested Debug fields can be named `right`; the assertion label is less indented.
            if let Some(value) = excerpt
                .lines()
                .filter(|line| line.trim_start().starts_with(label))
                .min_by_key(|line| line.len() - line.trim_start().len())
            {
                let mut value = value.trim().to_string();
                for (pattern, placeholder) in NONCES.iter() {
                    value = pattern.replace_all(&value, *placeholder).into_owned();
                }
                parts.push(truncate(&value, 200));
            }
        }
        return parts.join(" | ");
    }
    signature
}

pub fn failure_summary(excerpt: &str) -> String {
    let signature = assertion_signature(excerpt);
    match signature.lines().next() {
        Some(line) if comparison_assertion(line) => line.to_string(),
        Some(line) => truncate(line, 200),
        None => "(no failure excerpt)".to_string(),
    }
}

fn comparison_assertion(header: &str) -> bool {
    [
        "assertion `left == right` failed",
        "assertion `left != right` failed",
    ]
    .iter()
    .any(|prefix| {
        header
            .strip_prefix(prefix)
            .is_some_and(|rest| rest.is_empty() || rest.starts_with(':') || rest.starts_with(" | "))
    })
}

pub fn disk_full(excerpt: &str) -> bool {
    let lower = excerpt.to_lowercase();
    lower.contains("no space left on device")
        || lower.contains("(os error 28)")
        || lower.contains("storagefull")
}

#[doc(hidden)]
pub fn names_identity(text: &str, identity: &str) -> bool {
    fn identity_char(c: char) -> bool {
        c.is_alphanumeric() || matches!(c, '_' | ':' | '$' | '/' | '.' | '-')
    }
    text.match_indices(identity).any(|(start, _)| {
        let end = start + identity.len();
        !text[..start].chars().next_back().is_some_and(identity_char)
            && !text[end..].chars().next().is_some_and(identity_char)
    })
}

pub fn meaningful_diagnostic(signature: &str) -> bool {
    signature.len() >= 16
        && [
            "assert",
            "error[",
            "error:",
            "error ts",
            "timeout",
            "no space left",
            "permission denied",
        ]
        .iter()
        .any(|word| signature.to_lowercase().contains(word))
}

#[doc(hidden)]
pub fn infrastructure_signature(shape: Option<&str>, kind: Option<&str>) -> String {
    format!(
        "infra-shape-v1:substrate:{};kind:{}",
        shape.unwrap_or("unrecorded"),
        kind.unwrap_or("unknown")
    )
}

pub fn lane_signature(diagnostic: &str) -> String {
    let lines: Vec<_> = diagnostic.lines().map(str::trim).collect();
    let mut named = Vec::new();
    for (index, line) in lines.iter().enumerate() {
        if (line.starts_with("error[") || line.starts_with("error:") || line.contains(": error TS"))
            && !line.contains("could not compile")
            && !line.contains("aborting due to")
        {
            named.push(*line);
            if let Some(location) = lines
                .iter()
                .skip(index + 1)
                .take(4)
                .find(|line| line.starts_with("-->"))
            {
                named.push(*location);
            }
        }
    }
    if named.is_empty() {
        diagnostic.trim().to_string()
    } else {
        named.join("\n")
    }
}
