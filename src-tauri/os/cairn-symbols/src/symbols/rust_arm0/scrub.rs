//! Credential-only scrubber for emitted Rep S prompts.
//!
//! Redacts PEM private keys, known provider/VCS/chat tokens, and high-entropy
//! quoted secrets while preserving Rust lifetimes, normal string literals,
//! attributes, comments, and file paths.

use std::sync::OnceLock;

use regex::Regex;

fn pem_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(r"(?s)-----BEGIN ([A-Z0-9 ]*KEY)-----.*?-----END [A-Z0-9 ]*KEY-----")
            .expect("valid PEM regex")
    })
}

fn token_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| {
        Regex::new(
            r"(?:sk-(?:proj-|ant-)?[A-Za-z0-9_-]{20,}|gh[pousr]_[A-Za-z0-9]{30,}|github_pat_[A-Za-z0-9_]{30,}|xox[baprs]-[A-Za-z0-9-]{12,})",
        )
        .expect("valid token regex")
    })
}

fn opaque_double_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r#""([A-Za-z0-9+/]{40,}={0,2})""#).expect("valid opaque regex"))
}

fn opaque_single_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"'([A-Za-z0-9+/]{40,}={0,2})'").expect("valid opaque regex"))
}

fn is_token_boundary_char(ch: char) -> bool {
    !(ch.is_ascii_alphanumeric() || ch == '_' || ch == '.' || ch == '/' || ch == '-')
}

fn shannon_entropy(s: &str) -> f64 {
    if s.is_empty() {
        return 0.0;
    }
    let mut counts = [0usize; 256];
    let bytes = s.as_bytes();
    for &b in bytes {
        counts[b as usize] += 1;
    }
    let len = bytes.len() as f64;
    let mut entropy = 0.0;
    for &c in &counts {
        if c > 0 {
            let p = c as f64 / len;
            entropy -= p * p.log2();
        }
    }
    entropy
}

fn is_opaque_secret(val: &str) -> bool {
    if val.contains('/') && !val.ends_with('=') {
        return false;
    }
    let is_hex = val.bytes().all(|b| b.is_ascii_hexdigit());
    let entropy = shannon_entropy(val);
    if is_hex {
        return entropy >= 3.55;
    }
    if entropy < 4.7 {
        return false;
    }
    let has_digit = val.bytes().any(|b| b.is_ascii_digit());
    let has_upper = val.bytes().any(|b| b.is_ascii_uppercase());
    let has_lower = val.bytes().any(|b| b.is_ascii_lowercase());
    has_digit && has_upper && has_lower
}

/// Scrub PEM keys, known token shapes, and high-entropy quoted secrets from `text`.
pub fn scrub(text: &str) -> String {
    if text.is_empty() {
        return String::new();
    }

    // 1. PEM private-key blocks, preserving line count.
    let step1 = pem_re().replace_all(text, |caps: &regex::Captures<'_>| {
        let full = caps.get(0).map(|m| m.as_str()).unwrap_or("");
        let label = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        let expected_end = format!("-----END {label}-----");
        if !full.ends_with(&expected_end) {
            return full.to_string();
        }
        let newlines = full.bytes().filter(|&b| b == b'\n').count();
        let mut out = String::with_capacity(14 + newlines);
        out.push_str("[REDACTED KEY]");
        for _ in 0..newlines {
            out.push('\n');
        }
        out
    });

    // 2. Known token shapes with manual non-[\w./-] boundary checks.
    let mut step2 = String::with_capacity(step1.len());
    let mut last = 0usize;
    for m in token_re().find_iter(&step1) {
        let before_ok = step1[..m.start()]
            .chars()
            .next_back()
            .is_none_or(is_token_boundary_char);
        let after_ok = step1[m.end()..]
            .chars()
            .next()
            .is_none_or(is_token_boundary_char);
        if before_ok && after_ok {
            step2.push_str(&step1[last..m.start()]);
            step2.push_str("[REDACTED TOKEN]");
            last = m.end();
        }
    }
    step2.push_str(&step1[last..]);

    // 3. Quoted opaque high-entropy literals (double-quoted and single-quoted).
    let step3 = opaque_double_re().replace_all(&step2, |caps: &regex::Captures<'_>| {
        let inner = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        if is_opaque_secret(inner) {
            "\"[REDACTED SECRET]\"".to_string()
        } else {
            caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
        }
    });
    let step4 = opaque_single_re().replace_all(&step3, |caps: &regex::Captures<'_>| {
        let inner = caps.get(1).map(|m| m.as_str()).unwrap_or("");
        if is_opaque_secret(inner) {
            "'[REDACTED SECRET]'".to_string()
        } else {
            caps.get(0).map(|m| m.as_str()).unwrap_or("").to_string()
        }
    });

    step4.into_owned()
}
