//! Value types for thread-owned durable buckets (tenet 1551).
//!
//! A bucket is a named, quota'd set of paths owned by one thread. These are
//! the validated forms every layer shares: the service that stores bindings,
//! the `create_bucket` card, and the grant matcher (cairn/9600), which relies
//! on [`BucketPath`] being canonical so that one path has one spelling.

use serde::{Deserialize, Serialize};

/// The most a single bucket may be granted: 1 TiB of live logical bytes.
pub const MAX_BUCKET_BYTES: u64 = 1 << 40;
/// The longest superseded-blob retention a bucket may ask for.
pub const MAX_RETENTION_DAYS: u32 = 3650;
/// The longest a canonical path may be, in bytes.
pub const MAX_PATH_BYTES: usize = 1024;
/// The longest one path segment may be, in bytes.
pub const MAX_SEGMENT_BYTES: usize = 255;
/// The longest a lineage note may be, in bytes.
pub const MAX_LINEAGE_BYTES: usize = 2048;

/// A bucket's name: `[a-z0-9][a-z0-9-]{0,62}`, unique among one thread's live
/// buckets.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BucketName(String);

impl BucketName {
    pub fn parse(name: &str) -> Result<Self, String> {
        let bytes = name.as_bytes();
        let valid = !bytes.is_empty()
            && bytes.len() <= 63
            && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
            && bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
        if valid {
            Ok(Self(name.to_string()))
        } else {
            Err(format!(
                "`{name}` is not a bucket name: 1 to 63 characters of a-z, 0-9 and '-', starting with a letter or digit"
            ))
        }
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BucketName {
    type Error = String;
    fn try_from(value: String) -> Result<Self, String> {
        Self::parse(&value)
    }
}

impl From<BucketName> for String {
    fn from(value: BucketName) -> String {
        value.0
    }
}

/// A canonical path inside a bucket: `/`-separated segments with no leading or
/// trailing slash, no empty, `.` or `..` segment, no percent-escape, backslash
/// or control character. Parsing never rewrites a path into another spelling;
/// anything not already canonical is refused, so a path names one binding
/// chain however it is written.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BucketPath(String);

impl BucketPath {
    pub fn parse(path: &str) -> Result<Self, String> {
        let refuse = |why: &str| Err(format!("`{path}` is not a bucket path: {why}"));
        if path.is_empty() {
            return refuse("it is empty");
        }
        if path.len() > MAX_PATH_BYTES {
            return refuse("it is longer than 1024 bytes");
        }
        if path.starts_with('/') {
            return refuse("it starts with '/'; bucket paths are relative to the bucket");
        }
        if path.chars().any(char::is_control) {
            return refuse("it contains a control character");
        }
        if path.contains('%') {
            return refuse("it contains '%'; paths are never percent-escaped");
        }
        if path.contains('\\') {
            return refuse("it contains '\\'; segments are separated by '/'");
        }
        for segment in path.split('/') {
            match segment {
                "" => return refuse("it has an empty segment"),
                "." | ".." => return refuse("it has a '.' or '..' segment"),
                s if s.len() > MAX_SEGMENT_BYTES => {
                    return refuse("a segment is longer than 255 bytes")
                }
                _ => {}
            }
        }
        Ok(Self(path.to_string()))
    }

    /// A listing prefix: empty, or a canonical path optionally ending in `/`.
    pub fn parse_prefix(prefix: &str) -> Result<String, String> {
        if prefix.is_empty() {
            return Ok(String::new());
        }
        let trimmed = prefix.strip_suffix('/').unwrap_or(prefix);
        Self::parse(trimmed)?;
        Ok(prefix.to_string())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for BucketPath {
    type Error = String;
    fn try_from(value: String) -> Result<Self, String> {
        Self::parse(&value)
    }
}

impl From<BucketPath> for String {
    fn from(value: BucketPath) -> String {
        value.0
    }
}

/// How long a superseded or deleted binding keeps its blob before GC may
/// collect it. The binding row itself is history and is never collected.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct RetentionPolicy {
    pub superseded_blob_retention_days: u32,
}

impl RetentionPolicy {
    pub fn validate(&self) -> Result<(), String> {
        if self.superseded_blob_retention_days > MAX_RETENTION_DAYS {
            return Err(format!(
                "superseded-blob retention is at most {MAX_RETENTION_DAYS} days"
            ));
        }
        Ok(())
    }

    pub fn retention_ms(&self) -> i64 {
        i64::from(self.superseded_blob_retention_days) * 86_400_000
    }
}

/// What the bytes are, as the operator accepted it on the card.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Sensitivity {
    /// Working data any of the project's agents may see.
    Internal,
    /// Data whose disclosure outside the project would matter.
    Confidential,
    /// Data that must reach no one beyond the grants that name it.
    Restricted,
}

impl Sensitivity {
    pub const ALL: [Sensitivity; 3] = [Self::Internal, Self::Confidential, Self::Restricted];

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Internal => "internal",
            Self::Confidential => "confidential",
            Self::Restricted => "restricted",
        }
    }

    pub fn parse(value: &str) -> Result<Self, String> {
        Self::ALL
            .into_iter()
            .find(|s| s.as_str() == value)
            .ok_or_else(|| {
                format!("`{value}` is not a sensitivity: internal, confidential or restricted")
            })
    }
}

/// The quota as the card prints it, in GiB with up to two decimals.
pub fn format_gib(bytes: u64) -> String {
    let gib = bytes as f64 / (1u64 << 30) as f64;
    let text = format!("{gib:.2}");
    let text = text.trim_end_matches('0').trim_end_matches('.');
    format!("{text} GiB")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_lowercase_slugs() {
        for ok in ["a", "0", "build-cache", &"a".repeat(63)] {
            assert!(BucketName::parse(ok).is_ok(), "{ok}");
        }
        for bad in ["", "-a", "A", "a_b", "a.b", "a/b", &"a".repeat(64)] {
            assert!(BucketName::parse(bad).is_err(), "{bad}");
        }
    }

    #[test]
    fn only_canonical_paths_parse() {
        for ok in [
            "a",
            "a/b.txt",
            "data/2026/12/x.parquet",
            "ü/..x",
            "a/.hidden",
        ] {
            assert_eq!(BucketPath::parse(ok).unwrap().as_str(), ok);
        }
        for bad in [
            "", "/a", "a/", "a//b", "./a", "a/..", "a/../b", "a%2Fb", "a\\b", "a\nb", "a\u{7f}",
        ] {
            assert!(BucketPath::parse(bad).is_err(), "{bad:?}");
        }
        assert!(BucketPath::parse(&"a".repeat(256)).is_err());
        assert!(BucketPath::parse(&["a"; 600].join("/")).is_err());
        assert!(serde_json::from_str::<BucketPath>("\"../x\"").is_err());
    }

    #[test]
    fn prefixes_allow_a_trailing_slash() {
        assert_eq!(BucketPath::parse_prefix("").unwrap(), "");
        assert_eq!(BucketPath::parse_prefix("a/b/").unwrap(), "a/b/");
        assert!(BucketPath::parse_prefix("/").is_err());
        assert!(BucketPath::parse_prefix("a//").is_err());
    }

    #[test]
    fn quotas_print_in_gib() {
        assert_eq!(format_gib(1 << 30), "1 GiB");
        assert_eq!(format_gib(3 << 29), "1.5 GiB");
        assert_eq!(format_gib(100 << 30), "100 GiB");
    }
}
