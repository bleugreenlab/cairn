#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SourceTrust {
    SignedIndex {
        index_ref: String,
        keys: Vec<TrustedKey>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TrustedKey {
    pub id: String,
    pub minisign_public_key: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LibrarySource {
    pub id: String,
    pub label: String,
    pub url: String,
    pub git_ref: String,
    pub trust: SourceTrust,
}

impl LibrarySource {
    pub fn index_ref(&self) -> &str {
        match &self.trust {
            SourceTrust::SignedIndex { index_ref, .. } => index_ref,
        }
    }

    pub fn is_url(&self, url: &str) -> bool {
        same_repository(&self.url, url)
    }
}

pub const CAIRN_LIBRARY_ID: &str = "cairn-library";
pub const CAIRN_LIBRARY_URL: &str = "https://github.com/bleugreenlab/cairn-library";

const CAIRN_LIBRARY_KEYS: &[(&str, &str)] = &[];

pub fn cairn_library() -> LibrarySource {
    LibrarySource {
        id: CAIRN_LIBRARY_ID.to_string(),
        label: "Cairn library".to_string(),
        url: CAIRN_LIBRARY_URL.to_string(),
        git_ref: "main".to_string(),
        trust: SourceTrust::SignedIndex {
            index_ref: "cairn-index".to_string(),
            keys: CAIRN_LIBRARY_KEYS
                .iter()
                .map(|(id, key)| TrustedKey {
                    id: (*id).to_string(),
                    minisign_public_key: (*key).to_string(),
                })
                .collect(),
        },
    }
}

pub fn configured_sources() -> Vec<LibrarySource> {
    vec![cairn_library()]
}

pub fn source_for_url<'a>(sources: &'a [LibrarySource], url: &str) -> Option<&'a LibrarySource> {
    sources.iter().find(|source| source.is_url(url))
}

pub const MOVED_TO_LIBRARY: &[&str] = &[
    "linear",
    "sentry",
    "notion",
    "supabase",
    "cloudflare",
    "vercel",
    "stripe",
    "deepwiki",
    "wolfram",
];

pub fn same_repository(left: &str, right: &str) -> bool {
    normalize_repository(left) == normalize_repository(right)
}

fn normalize_repository(url: &str) -> String {
    let trimmed = url.trim().trim_end_matches('/');
    let trimmed = trimmed.strip_suffix(".git").unwrap_or(trimmed);
    match url::Url::parse(trimmed) {
        Ok(parsed) => format!(
            "{}://{}{}",
            parsed.scheme(),
            parsed.host_str().unwrap_or("").to_ascii_lowercase(),
            parsed.path().trim_end_matches('/')
        ),
        Err(_) => trimmed.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn exactly_one_source_is_configured_and_it_is_signed() {
        let sources = configured_sources();
        assert_eq!(sources.len(), 1);
        let library = &sources[0];
        assert_eq!(library.url, "https://github.com/bleugreenlab/cairn-library");
        assert_eq!(library.git_ref, "main");
        assert_eq!(library.index_ref(), "cairn-index");
        assert!(matches!(library.trust, SourceTrust::SignedIndex { .. }));
    }

    #[test]
    fn locks_resolve_to_their_source_by_repository() {
        let sources = configured_sources();
        assert!(source_for_url(
            &sources,
            "https://github.com/bleugreenlab/cairn-library.git"
        )
        .is_some());
        assert!(
            source_for_url(&sources, "https://GitHub.com/bleugreenlab/cairn-library/").is_some()
        );
        assert!(source_for_url(&sources, "https://github.com/someone/else").is_none());
    }

    #[test]
    fn the_moved_packs_are_the_nine_bundled_connector_packs() {
        assert_eq!(MOVED_TO_LIBRARY.len(), 9);
        assert!(!MOVED_TO_LIBRARY.contains(&"core"));
        assert!(
            !MOVED_TO_LIBRARY.contains(&"matlab"),
            "a pack shipping a machine service cannot move to a library source"
        );
    }
}
