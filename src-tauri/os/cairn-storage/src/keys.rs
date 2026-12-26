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

pub fn validate_backup_secrets_prefix(prefix: &str) -> Result<(), KeyError> {
    normalize_prefix(prefix)?;
    if prefix.split('/').any(|segment| segment.starts_with('.')) {
        return Err(KeyError);
    }
    Ok(())
}

pub fn backup_secrets_key(prefix: &str, name: &str) -> Result<String, KeyError> {
    validate_backup_secrets_prefix(prefix)?;
    if name.split('/').any(|segment| {
        segment.is_empty()
            || segment.starts_with('.')
            || segment.chars().any(|ch| ch == '\\' || ch.is_control())
    }) {
        return Err(KeyError);
    }
    namespaced(prefix, "backups/secrets/", name)
}

pub fn sccache_key(prefix: &str, name: &str) -> Result<String, KeyError> {
    namespaced(prefix, "sccache/", name)
}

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
        assert_eq!(
            backup_secrets_key("team/", "instance/index.json").unwrap(),
            "team/backups/secrets/instance/index.json"
        );
        for invalid in [
            "",
            "../index.json",
            ".private/index.json",
            "a//b",
            "a\\b",
            "a\nb",
        ] {
            assert!(backup_secrets_key("", invalid).is_err(), "{invalid:?}");
        }
        assert!(validate_backup_secrets_prefix("").is_ok());
        assert!(validate_backup_secrets_prefix("team/snapshots/").is_ok());
        for invalid in [".private", "team/.private/", "team//nested", "/", "team/.."] {
            assert!(
                validate_backup_secrets_prefix(invalid).is_err(),
                "{invalid:?}"
            );
            assert!(backup_secrets_key(invalid, "instance/index.json").is_err());
        }
        assert!(backup_db_key("/team", "x").is_err());
        assert!(backup_db_key("/", "x").is_err());
        assert!(backup_db_key("", "").is_err());
        assert!(backup_db_key("", "dir/").is_err());
        assert!(backup_jj_key("", "../db/x").is_err());
        assert!(sccache_key("", "a/./b").is_err());
        assert!(sccache_key("", "a\u{0}b").is_err());
    }
}
