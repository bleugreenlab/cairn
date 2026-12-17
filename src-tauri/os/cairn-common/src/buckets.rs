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

#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct BucketPath(String);

impl BucketPath {
    pub fn parse(raw: &str) -> Result<Self, String> {
        Self::from_segments(cairn_uri::bucket::canonical_segments(raw)?)
    }

    pub fn from_segments(segments: Vec<String>) -> Result<Self, String> {
        if segments.is_empty() {
            return Err(
                "a bucket path names at least one segment; an empty path is the bucket root".into(),
            );
        }
        cairn_uri::bucket::validate_segments(&segments)?;
        Ok(Self(segments.join("/")))
    }

    pub fn from_stored(stored: &str) -> Result<Self, String> {
        Self::from_segments(stored.split('/').map(str::to_string).collect())
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn segments(&self) -> Vec<String> {
        self.0.split('/').map(str::to_string).collect()
    }
}

impl TryFrom<String> for BucketPath {
    type Error = String;
    fn try_from(value: String) -> Result<Self, String> {
        Self::from_stored(&value)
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
    fn paths_decode_once_and_store_one_form() {
        for (raw, stored) in [
            ("a", "a"),
            ("a/b.txt", "a/b.txt"),
            ("data/2026/12/x.parquet", "data/2026/12/x.parquet"),
            ("ü/..x", "ü/..x"),
            ("a/.hidden", "a/.hidden"),
            ("a%25b", "a%b"),
            ("exp%201/a", "exp 1/a"),
            ("a/b/", "a/b"),
        ] {
            let path = BucketPath::parse(raw).unwrap();
            assert_eq!(path.as_str(), stored, "{raw}");
            assert_eq!(BucketPath::from_stored(stored).unwrap(), path);
        }
        for bad in [
            "", "/", "/a", "a//b", "./a", "a/..", "a/../b", "a%2Fb", "a\\b", "a\nb", "a\u{7f}",
            "%zz",
        ] {
            assert!(BucketPath::parse(bad).is_err(), "{bad:?}");
        }
        assert!(BucketPath::parse(&["a"; 600].join("/")).is_err());
        assert!(serde_json::from_str::<BucketPath>("\"../x\"").is_err());
        let literal: BucketPath = serde_json::from_str("\"a%b\"").unwrap();
        assert_eq!(literal.segments(), vec!["a%b"]);
    }

    #[test]
    fn the_index_and_the_place_grammar_agree() {
        use cairn_uri::bucket::canonical_segments;
        for raw in [
            "a",
            "a/b",
            "a/b/",
            "%61",
            "a%25b",
            "a%2Fb",
            "a%5Cb",
            "%2e%2e",
            "%252e%252e",
            "..",
            ".",
            "a//b",
            "/a",
            "",
            "/",
            "a?b",
            "a#b",
            "caf%C3%A9",
            "%zz",
            "a%00b",
            "a b",
        ] {
            let place = canonical_segments(raw).ok().filter(|s| !s.is_empty());
            let path = BucketPath::parse(raw).ok().map(|path| path.segments());
            assert_eq!(place, path, "{raw:?}");
        }
    }

    #[test]
    fn quotas_print_in_gib() {
        assert_eq!(format_gib(1 << 30), "1 GiB");
        assert_eq!(format_gib(3 << 29), "1.5 GiB");
        assert_eq!(format_gib(100 << 30), "100 GiB");
    }
}
