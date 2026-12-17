//! Object keys are not filesystem paths.
//!
//! Content blobs live at `blobs/sha256/<first-two>/<hash>`. Namespaces such as
//! `backups/db/`, `backups/jj/` and `sccache/` sit beneath an optional relative
//! prefix. A key is percent-encoded exactly once, by [`encode_key`], for both
//! the request URL and its signature.
#[derive(Debug, thiserror::Error)]
#[error("invalid storage key")]
pub struct KeyError;

pub fn validate_hash(hash: &str) -> Result<(), KeyError> {
    if hash.len() == 64
        && hash
            .bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    {
        Ok(())
    } else {
        Err(KeyError)
    }
}

pub fn blob_key(hash: &str) -> Result<String, KeyError> {
    validate_hash(hash)?;
    Ok(format!("blobs/sha256/{}/{hash}", &hash[..2]))
}

/// Normalizes a relative namespace prefix to `""` or `"segment/.../"`.
///
/// One trailing slash is accepted. A leading slash (including `"/"` alone),
/// empty interior segments, dot segments, backslashes and control characters
/// are refused.
pub fn normalize_prefix(prefix: &str) -> Result<String, KeyError> {
    if prefix.starts_with('/') {
        return Err(KeyError);
    }
    let prefix = prefix.strip_suffix('/').unwrap_or(prefix);
    if prefix.is_empty() {
        return Ok(String::new());
    }
    if prefix
        .split('/')
        .any(|s| s.is_empty() || s == "." || s == "..")
        || prefix.chars().any(|c| c.is_control() || c == '\\')
    {
        return Err(KeyError);
    }
    Ok(format!("{prefix}/"))
}

pub fn prefixed_key(prefix: &str, key: &str) -> Result<String, KeyError> {
    let prefix = normalize_prefix(prefix)?;
    encode_key(key)?;
    Ok(format!("{prefix}{key}"))
}

fn namespaced(prefix: &str, namespace: &str, name: &str) -> Result<String, KeyError> {
    if name.is_empty() || name.ends_with('/') {
        return Err(KeyError);
    }
    prefixed_key(prefix, &format!("{namespace}{name}"))
}

pub fn backup_db_key(prefix: &str, name: &str) -> Result<String, KeyError> {
    namespaced(prefix, "backups/db/", name)
}

pub fn backup_jj_key(prefix: &str, name: &str) -> Result<String, KeyError> {
    namespaced(prefix, "backups/jj/", name)
}

pub fn sccache_key(prefix: &str, name: &str) -> Result<String, KeyError> {
    namespaced(prefix, "sccache/", name)
}

/// Encode raw UTF-8 once. Refuse dot segments before URL normalization.
pub fn encode_key(key: &str) -> Result<String, KeyError> {
    if key.is_empty()
        || key.starts_with('/')
        || key.chars().any(char::is_control)
        || key.split('/').any(|s| s == "." || s == "..")
    {
        return Err(KeyError);
    }
    Ok(percent_encode(key.as_bytes(), true))
}

/// SigV4 `UriEncode`: every byte except unreserved characters becomes an
/// uppercase `%XX`; `/` is kept only when `slash` is set (object paths).
pub(crate) fn percent_encode(bytes: &[u8], slash: bool) -> String {
    use std::fmt::Write;
    let mut out = String::with_capacity(bytes.len());
    for &b in bytes {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) || (slash && b == b'/') {
            out.push(b as char);
        } else {
            write!(&mut out, "%{b:02X}").unwrap();
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keys_are_exact() {
        let hash = "a".repeat(64);
        assert_eq!(blob_key(&hash).unwrap(), format!("blobs/sha256/aa/{hash}"));
        assert!(blob_key(&hash.to_uppercase()).is_err());
        assert!(blob_key(&"a".repeat(63)).is_err());
        assert!(blob_key(&"g".repeat(64)).is_err());
        assert_eq!(
            encode_key("雪/a +%?#").unwrap(),
            "%E9%9B%AA/a%20%2B%25%3F%23"
        );
        assert!(encode_key("a/../b").is_err());
        assert!(encode_key("./b").is_err());
        assert!(encode_key("/b").is_err());
        assert!(encode_key("a\nb").is_err());
    }

    #[test]
    fn prefixes_are_relative_and_normalized() {
        assert_eq!(normalize_prefix("").unwrap(), "");
        assert_eq!(normalize_prefix("a").unwrap(), "a/");
        assert_eq!(normalize_prefix("a/b/").unwrap(), "a/b/");
        for bad in [
            "/", "/a", "//", "a//", "a//b", "a/./b", "..", "a/..", "a\\b", "a\u{7}b", "a\nb",
        ] {
            assert!(normalize_prefix(bad).is_err(), "{bad:?}");
        }
    }

    #[test]
    fn namespaces_compose_beneath_the_prefix() {
        assert_eq!(
            backup_db_key("", "2026-12-05.db").unwrap(),
            "backups/db/2026-12-05.db"
        );
        assert_eq!(
            backup_jj_key("team/", "repo.tar").unwrap(),
            "team/backups/jj/repo.tar"
        );
        assert_eq!(
            sccache_key("team/ci", "a/b/c").unwrap(),
            "team/ci/sccache/a/b/c"
        );
        assert!(backup_db_key("/team", "x").is_err());
        assert!(backup_db_key("/", "x").is_err());
        assert!(backup_db_key("", "").is_err());
        assert!(backup_db_key("", "dir/").is_err());
        assert!(backup_jj_key("", "../db/x").is_err());
        assert!(sccache_key("", "a/./b").is_err());
        assert!(sccache_key("", "a\u{0}b").is_err());
    }
}
