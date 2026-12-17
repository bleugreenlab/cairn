pub mod cache;
pub mod derive;
pub mod git;
pub mod index;
pub mod marketplace;
pub mod source;
pub mod stage;
pub mod verify;

#[cfg(any(test, feature = "test-support"))]
pub mod test_support;

pub use index::{EntryOrigin, IndexEntry, IndexItem, IndexSource, LibraryIndex, INDEX_FORMAT};
pub use source::{configured_sources, LibrarySource, SourceTrust, TrustedKey, MOVED_TO_LIBRARY};
pub use verify::{EntryRefusal, VerifiedIndex};

pub fn is_full_commit(value: &str) -> bool {
    value.len() == 40
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

pub fn is_safe_relative(path: &str) -> bool {
    if path.is_empty() {
        return true;
    }
    !path.starts_with('/')
        && !path.contains('\\')
        && path
            .split('/')
            .all(|segment| !segment.is_empty() && segment != "." && segment != "..")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_full_lowercase_commits_count() {
        assert!(is_full_commit("0123456789abcdef0123456789abcdef01234567"));
        assert!(!is_full_commit("0123456"));
        assert!(!is_full_commit("0123456789ABCDEF0123456789abcdef01234567"));
        assert!(!is_full_commit("main"));
    }

    #[test]
    fn relative_paths_cannot_escape() {
        assert!(is_safe_relative(""));
        assert!(is_safe_relative("plugins/linear"));
        assert!(!is_safe_relative("/etc"));
        assert!(!is_safe_relative("plugins/../.."));
        assert!(!is_safe_relative("./plugins"));
        assert!(!is_safe_relative("plugins//x"));
        assert!(!is_safe_relative("a\\b"));
    }
}
