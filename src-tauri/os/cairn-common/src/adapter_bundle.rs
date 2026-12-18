use std::collections::BTreeSet;
use std::fmt;

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

pub const ADAPTER_CONFIG: &str = "adapter_config.json";
pub const ADAPTER_WEIGHTS: &str = "adapter_model.safetensors";
pub const INSTINCT_MANIFEST: &str = "instinct_manifest.json";

pub const ALLOWED: [&str; 3] = [ADAPTER_CONFIG, ADAPTER_WEIGHTS, INSTINCT_MANIFEST];
pub const REQUIRED: [&str; 2] = [ADAPTER_CONFIG, ADAPTER_WEIGHTS];

pub const MAX_JSON_BYTES: u64 = 1024 * 1024;
pub const MAX_WEIGHTS_BYTES: u64 = 2 * 1024 * 1024 * 1024;

pub const CONTENT_KEY_PREFIX: &str = "bucket-";
const CONTENT_KEY_HEX: usize = 16;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BundleFile {
    pub relpath: String,
    pub sha256: String,
    pub size: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Bundle {
    pub files: Vec<BundleFile>,
    pub digest: String,
    pub content_key: String,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum BundleError {
    Unexpected(String),
    Duplicate(String),
    Missing(&'static str),
    BadDigest {
        relpath: String,
        sha256: String,
    },
    TooLarge {
        relpath: String,
        size: u64,
        max: u64,
    },
}

impl fmt::Display for BundleError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Unexpected(relpath) => write!(
                f,
                "`{relpath}` is not part of an adapter bundle, which holds only {}, {} and optionally {} directly under its prefix",
                ADAPTER_CONFIG, ADAPTER_WEIGHTS, INSTINCT_MANIFEST
            ),
            Self::Duplicate(relpath) => write!(f, "`{relpath}` appears twice"),
            Self::Missing(relpath) => write!(f, "the bundle has no `{relpath}`"),
            Self::BadDigest { relpath, sha256 } => write!(
                f,
                "`{relpath}`'s sha256 `{sha256}` is not 64 lowercase hex characters"
            ),
            Self::TooLarge { relpath, size, max } => {
                write!(f, "`{relpath}` is {size} bytes, over the {max} an adapter bundle allows")
            }
        }
    }
}

impl std::error::Error for BundleError {}

fn cap(relpath: &str) -> u64 {
    if relpath == ADAPTER_WEIGHTS {
        MAX_WEIGHTS_BYTES
    } else {
        MAX_JSON_BYTES
    }
}

fn is_sha256(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

pub fn validate(files: &[BundleFile]) -> Result<Bundle, BundleError> {
    let mut seen = BTreeSet::new();
    for file in files {
        if !ALLOWED.contains(&file.relpath.as_str()) {
            return Err(BundleError::Unexpected(file.relpath.clone()));
        }
        if !seen.insert(file.relpath.as_str()) {
            return Err(BundleError::Duplicate(file.relpath.clone()));
        }
        if !is_sha256(&file.sha256) {
            return Err(BundleError::BadDigest {
                relpath: file.relpath.clone(),
                sha256: file.sha256.clone(),
            });
        }
        let max = cap(&file.relpath);
        if file.size > max {
            return Err(BundleError::TooLarge {
                relpath: file.relpath.clone(),
                size: file.size,
                max,
            });
        }
    }
    if let Some(missing) = REQUIRED.iter().find(|name| !seen.contains(*name)) {
        return Err(BundleError::Missing(missing));
    }
    let mut files = files.to_vec();
    files.sort_by(|a, b| a.relpath.cmp(&b.relpath));
    let digest = bundle_digest(&files);
    Ok(Bundle {
        content_key: content_key(&digest),
        total_bytes: files.iter().map(|file| file.size).sum(),
        files,
        digest,
    })
}

pub fn bundle_digest(files: &[BundleFile]) -> String {
    let mut sorted: Vec<&BundleFile> = files.iter().collect();
    sorted.sort_by(|a, b| a.relpath.cmp(&b.relpath));
    let mut hasher = Sha256::new();
    for file in sorted {
        hasher.update(file.relpath.as_bytes());
        hasher.update([0]);
        hasher.update(file.sha256.as_bytes());
        hasher.update(b"\n");
    }
    hex::encode(hasher.finalize())
}

pub fn content_key(digest: &str) -> String {
    format!(
        "{CONTENT_KEY_PREFIX}{}",
        &digest[..CONTENT_KEY_HEX.min(digest.len())]
    )
}

pub fn is_content_key(name: &str) -> bool {
    name.strip_prefix(CONTENT_KEY_PREFIX).is_some_and(|hex| {
        hex.len() == CONTENT_KEY_HEX && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
    })
}

pub fn is_reserved_name(name: &str) -> bool {
    name.trim().starts_with(CONTENT_KEY_PREFIX)
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct GrantUrl(String);

impl GrantUrl {
    pub fn new(url: impl Into<String>) -> Self {
        Self(url.into())
    }

    pub fn expose(&self) -> &str {
        &self.0
    }
}

impl fmt::Debug for GrantUrl {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("GrantUrl(<redacted>)")
    }
}

#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GrantHeader {
    pub name: String,
    value: String,
}

impl GrantHeader {
    pub fn new(name: impl Into<String>, value: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            value: value.into(),
        }
    }

    pub fn expose(&self) -> &str {
        &self.value
    }
}

impl fmt::Debug for GrantHeader {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "GrantHeader({}: <redacted>)", self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn file(relpath: &str, fill: char, size: u64) -> BundleFile {
        BundleFile {
            relpath: relpath.into(),
            sha256: fill.to_string().repeat(64),
            size,
        }
    }

    fn bundle() -> Vec<BundleFile> {
        vec![
            file(ADAPTER_CONFIG, 'a', 361),
            file(ADAPTER_WEIGHTS, 'b', 26_765_930),
            file(INSTINCT_MANIFEST, 'c', 900),
        ]
    }

    #[test]
    fn a_complete_bundle_validates_to_a_stable_order_independent_key() {
        let forward = validate(&bundle()).unwrap();
        let mut reversed = bundle();
        reversed.reverse();
        let backward = validate(&reversed).unwrap();
        assert_eq!(forward, backward);
        assert!(is_content_key(&forward.content_key));
        assert_eq!(forward.total_bytes, 361 + 26_765_930 + 900);
        assert_eq!(
            forward
                .files
                .iter()
                .map(|f| f.relpath.as_str())
                .collect::<Vec<_>>(),
            [ADAPTER_CONFIG, ADAPTER_WEIGHTS, INSTINCT_MANIFEST]
        );
        let without_manifest = validate(&bundle()[..2]).unwrap();
        assert_ne!(without_manifest.digest, forward.digest);
    }

    #[test]
    fn the_digest_is_sha256_over_sorted_relpath_and_sha_lines() {
        let files = bundle();
        let mut expected = Sha256::new();
        for f in &files {
            expected.update(format!("{}\0{}\n", f.relpath, f.sha256));
        }
        assert_eq!(bundle_digest(&files), hex::encode(expected.finalize()));
    }

    #[test]
    fn anything_but_the_allowed_files_is_refused() {
        for relpath in [
            "adapter_model.bin",
            "model.pt",
            "weights.pkl",
            "sub/adapter_config.json",
            "../adapter_config.json",
            ".hidden",
            "",
        ] {
            let mut files = bundle();
            files.push(file(relpath, 'd', 1));
            assert_eq!(
                validate(&files),
                Err(BundleError::Unexpected(relpath.into())),
                "{relpath}"
            );
        }
    }

    #[test]
    fn duplicates_missing_files_bad_digests_and_oversize_files_are_refused() {
        let mut files = bundle();
        files.push(file(ADAPTER_CONFIG, 'e', 1));
        assert_eq!(
            validate(&files),
            Err(BundleError::Duplicate(ADAPTER_CONFIG.into()))
        );
        assert_eq!(
            validate(&[file(ADAPTER_CONFIG, 'a', 1)]),
            Err(BundleError::Missing(ADAPTER_WEIGHTS))
        );
        assert_eq!(
            validate(&[file(ADAPTER_WEIGHTS, 'a', 1)]),
            Err(BundleError::Missing(ADAPTER_CONFIG))
        );
        let mut files = bundle();
        files[0].sha256 = "A".repeat(64);
        assert!(matches!(
            validate(&files),
            Err(BundleError::BadDigest { .. })
        ));
        let mut files = bundle();
        files[0].sha256 = "a".repeat(63);
        assert!(matches!(
            validate(&files),
            Err(BundleError::BadDigest { .. })
        ));
        let mut files = bundle();
        files[0].size = MAX_JSON_BYTES + 1;
        assert!(matches!(
            validate(&files),
            Err(BundleError::TooLarge { .. })
        ));
        let mut files = bundle();
        files[1].size = MAX_WEIGHTS_BYTES + 1;
        assert!(matches!(
            validate(&files),
            Err(BundleError::TooLarge { .. })
        ));
    }

    #[test]
    fn content_keys_and_reserved_names_are_recognised() {
        assert!(is_content_key("bucket-0123456789abcdef"));
        assert!(!is_content_key("bucket-0123456789ABCDEF"));
        assert!(!is_content_key("bucket-0123456789abcde"));
        assert!(!is_content_key("bucket-0123456789abcdef0"));
        assert!(!is_content_key("dinkling-gate25"));
        assert!(is_reserved_name("bucket-anything"));
        assert!(!is_reserved_name("dinkling-gate25"));
    }

    #[test]
    fn grant_secrets_never_print() {
        let url = GrantUrl::new("https://s3.example/blob?X-Amz-Signature=secret");
        let header = GrantHeader::new("authorization", "Bearer secret");
        let printed = format!("{url:?} {header:?}");
        assert!(!printed.contains("secret"), "{printed}");
        assert_eq!(
            serde_json::to_string(&url).unwrap(),
            "\"https://s3.example/blob?X-Amz-Signature=secret\""
        );
        assert_eq!(
            url.expose(),
            "https://s3.example/blob?X-Amz-Signature=secret"
        );
    }
}
