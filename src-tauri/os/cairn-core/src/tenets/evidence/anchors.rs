//! What a tenet names in code, and whether the merged tree still holds it.
//!
//! A merge can delete files and definitions that a tenet's words happen to
//! share while the mechanism the tenet describes lives on elsewhere: a rename,
//! a symbol that still has other definitions or uses, a rule whose named
//! functions were never touched. The tenet's own anchors (the identifiers,
//! paths and command-line flags its statement and rationale name) are the
//! check: [`TreeFacts`] is one walk of the tree at the merge commit, and the
//! judge is told which anchors are gone and which are still present.

use std::collections::HashSet;
use std::sync::LazyLock;

use regex::{Regex, RegexSet};

use crate::tenets::TenetView;

/// The most anchors taken from one tenet.
const MAX_ANCHORS: usize = 40;
/// A blob larger than this is not read for tokens: generated or vendored
/// data, not the code a tenet names.
const MAX_SCANNED_BLOB: usize = 2 << 20;
/// The most of each list shown to the judge.
const SHOWN: usize = 20;

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum Anchor {
    /// A code-shaped identifier: snake_case, camelCase, or a CONSTANT_NAME.
    Identifier(String),
    /// A file path or file name with a source extension.
    Path(String),
    /// A command-line flag such as `--signing-identity`.
    Flag(String),
}

impl Anchor {
    pub fn text(&self) -> &str {
        match self {
            Anchor::Identifier(text) | Anchor::Path(text) | Anchor::Flag(text) => text,
        }
    }
}

static URL: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[a-z][a-z0-9+.-]*://\S+").expect("valid URL pattern"));

static FLAG: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"(?:^|[^A-Za-z0-9-])(--[a-z][a-z0-9]*(?:-[a-z0-9]+)*)").expect("valid flag pattern")
});

static PATH: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"(?:[A-Za-z0-9_.@-]+/)*[A-Za-z0-9_@-][A-Za-z0-9_.@-]*\.(?:rs|ts|tsx|js|jsx|mjs|json|jsonc|yaml|yml|toml|md|mdx|sql|sh|py|css|html|swift)\b",
    )
    .expect("valid path pattern")
});

static IDENTIFIER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[A-Za-z_$][A-Za-z0-9_$]*").expect("valid identifier pattern"));

static TOKEN: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"--[A-Za-z0-9][A-Za-z0-9-]*|[A-Za-z_$][A-Za-z0-9_$]*").expect("valid token pattern")
});

/// Whether `token` reads as code rather than as a word: two or more
/// underscore-joined parts, or a lowercase letter followed by an uppercase
/// one (`isQueued`, `PeerOrigin`).
fn code_shaped(token: &str) -> bool {
    let parts = token.split('_').filter(|part| !part.is_empty()).count();
    if parts >= 2 && token.chars().any(|ch| ch.is_ascii_alphabetic()) {
        return true;
    }
    let chars: Vec<char> = token.chars().collect();
    chars
        .windows(2)
        .any(|pair| pair[0].is_ascii_lowercase() && pair[1].is_ascii_uppercase())
}

/// The anchors `text` names: flags, then paths, then identifiers, each in
/// order of first mention, without repeats.
pub fn anchors_in(text: &str) -> Vec<Anchor> {
    let text = URL.replace_all(text, " ").into_owned();
    let mut out: Vec<Anchor> = Vec::new();
    let push = |anchor: Anchor, out: &mut Vec<Anchor>| {
        if out.len() < MAX_ANCHORS && !out.contains(&anchor) {
            out.push(anchor);
        }
    };
    for captures in FLAG.captures_iter(&text) {
        push(Anchor::Flag(captures[1].to_string()), &mut out);
    }
    let mut rest = text.clone();
    for found in PATH.find_iter(&text) {
        let path = found.as_str().trim_start_matches("./");
        push(Anchor::Path(path.to_string()), &mut out);
        rest = rest.replace(found.as_str(), " ");
    }
    let rest = FLAG.replace_all(&rest, " ");
    for found in IDENTIFIER.find_iter(&rest) {
        if code_shaped(found.as_str()) {
            push(Anchor::Identifier(found.as_str().to_string()), &mut out);
        }
    }
    out
}

/// A tenet's anchors, from its statement and rationale.
pub fn anchors_of(view: &TenetView) -> Vec<Anchor> {
    let mut text = view.row.statement.clone();
    if let Some(rationale) = &view.row.rationale {
        text.push('\n');
        text.push_str(rationale);
    }
    anchors_in(&text)
}

/// Every anchor `tenets` name, for [`TreeFacts::scan`].
pub fn needles<'a>(tenets: impl IntoIterator<Item = &'a TenetView>) -> HashSet<String> {
    tenets
        .into_iter()
        .flat_map(anchors_of)
        .map(|anchor| anchor.text().to_string())
        .collect()
}

/// `path` and each of its tails that starts after a `/`, so a needle naming
/// `cairn-attention/src/push.rs` or a bare `tauri.conf.json` finds the file.
fn path_tails(path: &str) -> impl Iterator<Item = &str> {
    std::iter::once(path).chain(
        path.char_indices()
            .filter(|(_, ch)| *ch == '/')
            .map(move |(index, _)| &path[index + 1..]),
    )
}

/// The family keys `text` carries inside its identifiers (lowercased, `_` and
/// `-` dropped), each matched on its own: `set` is built from `keys` in
/// order, so a key nested in another (`mergecatchup` in
/// `mergecatchuprefusal`) never hides it.
fn families_in<'a>(
    text: &str,
    set: &RegexSet,
    keys: &[&'a String],
) -> impl Iterator<Item = &'a String> {
    let squashed: String = text
        .chars()
        .filter(|ch| *ch != '_' && *ch != '-')
        .flat_map(char::to_lowercase)
        .collect();
    let keys = keys.to_vec();
    set.matches(&squashed)
        .into_iter()
        .map(move |index| keys[index])
}

/// Which of the needles it was asked about one walk of a merged tree found:
/// a path needle when some file's path is it or ends in it on a directory
/// boundary, an identifier or flag when it occurs whole in some text file.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct TreeFacts {
    present: HashSet<String>,
    /// The family keys (see [`super::digest::family_key`]) found inside
    /// some identifier.
    families: HashSet<String>,
}

impl TreeFacts {
    /// Facts built directly, for tests.
    pub fn new(present: HashSet<String>, families: HashSet<String>) -> Self {
        Self { present, families }
    }

    /// Walk the tree of `commit` and look for each of `needles`, and for each
    /// of `families` inside identifiers (lowercased, `_` and `-` dropped).
    /// Binary files and files over [`MAX_SCANNED_BLOB`] are matched by path
    /// but not read. Synchronous: call it on the blocking pool.
    pub fn scan(
        store: &cairn_codec::objects::ObjectStore,
        commit: &str,
        needles: &HashSet<String>,
        families: &HashSet<String>,
    ) -> Result<Self, String> {
        use cairn_codec::objects::{ObjectReadError, ObjectReadLimits, TreeEntryKind};
        let limits = ObjectReadLimits::new(
            None,
            Some(1_000_000),
            Some(MAX_SCANNED_BLOB),
            std::time::Duration::from_secs(120),
        );
        let items = store
            .walk_commit(commit, "", &limits)
            .map_err(|error| format!("could not walk the tree of {commit}: {error}"))?;
        let mut family_keys: Vec<&String> = families.iter().collect();
        family_keys.sort();
        let family_set = if family_keys.is_empty() {
            None
        } else {
            Some(
                RegexSet::new(family_keys.iter().map(|key| regex::escape(key)))
                    .map_err(|error| format!("could not build the family pattern: {error}"))?,
            )
        };
        let mut present = HashSet::new();
        let mut found_families: HashSet<String> = HashSet::new();
        for item in items {
            if !matches!(item.kind, TreeEntryKind::Blob) {
                continue;
            }
            for tail in path_tails(&item.path) {
                if needles.contains(tail) {
                    present.insert(tail.to_string());
                }
            }
            if present.len() >= needles.len() && found_families.len() >= families.len() {
                continue;
            }
            let bytes = match store.blob(&item.oid, &limits) {
                Ok(bytes) => bytes,
                Err(ObjectReadError::BlobLimitExceeded { .. }) => continue,
                Err(error) => {
                    return Err(format!("could not read {} at {commit}: {error}", item.path))
                }
            };
            if bytes[..bytes.len().min(8000)].contains(&0) {
                continue;
            }
            let text = String::from_utf8_lossy(&bytes);
            for token in TOKEN.find_iter(&text) {
                let token = token.as_str();
                if needles.contains(token) && !present.contains(token) {
                    present.insert(token.to_string());
                }
            }
            if let Some(set) = &family_set {
                if found_families.len() < families.len() {
                    found_families.extend(families_in(&text, set, &family_keys).cloned());
                }
            }
        }
        Ok(Self {
            present,
            families: found_families,
        })
    }

    /// Whether some identifier carries the family key `key`.
    pub fn holds_family(&self, key: &str) -> bool {
        self.families.contains(key)
    }

    /// Whether the tree holds `needle`, one of those it was scanned for.
    pub fn holds(&self, needle: &str) -> bool {
        self.present.contains(needle)
    }

    /// The code `view` names, as the judge reads it: which anchors the tree
    /// no longer holds and which it still does. `None` when it names none.
    pub fn render_anchors(&self, view: &TenetView) -> Option<String> {
        let anchors = anchors_of(view);
        if anchors.is_empty() {
            return None;
        }
        let (present, gone): (Vec<&Anchor>, Vec<&Anchor>) =
            anchors.iter().partition(|anchor| self.holds(anchor.text()));
        let list = |items: &[&Anchor]| -> String {
            if items.is_empty() {
                return "none".to_string();
            }
            let mut shown: Vec<&str> = items.iter().take(SHOWN).map(|a| a.text()).collect();
            if items.len() > SHOWN {
                shown.push("…");
            }
            shown.join(", ")
        };
        Some(format!(
            "Code this tenet names, looked up in the tree at the merge commit ({} of {} still present):\n- gone: {}\n- still present: {}",
            present.len(),
            anchors.len(),
            list(&gone),
            list(&present)
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anchors_are_code_shaped_names_paths_and_flags() {
        let found = anchors_in(
            "The signer passes --signing-identity from tauri.conf.json; see \
             `asks_held_by_agent` in cairn-attention/src/push.rs:120 and promoteLane. \
             Blocking work is held (cairn://p/cairn/4136, scripts/rebuild.ts).",
        );
        assert_eq!(
            found,
            [
                Anchor::Flag("--signing-identity".into()),
                Anchor::Path("tauri.conf.json".into()),
                Anchor::Path("cairn-attention/src/push.rs".into()),
                Anchor::Path("scripts/rebuild.ts".into()),
                Anchor::Identifier("asks_held_by_agent".into()),
                Anchor::Identifier("promoteLane".into()),
            ]
        );
    }

    #[test]
    fn nested_families_are_each_found() {
        let (short, long) = (
            "mergecatchup".to_string(),
            "mergecatchuprefusal".to_string(),
        );
        let keys = [&short, &long];
        let set = RegexSet::new(keys.iter().map(|key| regex::escape(key))).unwrap();
        let found: Vec<&String> = families_in(
            "pub const MERGE_CATCH_UP_REFUSAL_MESSAGE: &str",
            &set,
            &keys,
        )
        .collect();
        assert_eq!(
            found,
            [&short, &long],
            "the shorter key does not hide the longer"
        );
        let found: Vec<&String> = families_in("fn mergeCatchUp()", &set, &keys).collect();
        assert_eq!(found, [&short]);
    }

    #[test]
    fn a_path_needle_matches_a_tail_on_a_directory_boundary() {
        let tails: Vec<&str> = path_tails("src-tauri/os/cairn-attention/src/push.rs").collect();
        assert!(tails.contains(&"cairn-attention/src/push.rs"));
        assert!(tails.contains(&"push.rs"));
        assert!(!tails.contains(&"attention/src/push.rs"));
    }
}
