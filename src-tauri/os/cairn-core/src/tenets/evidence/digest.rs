//! The merge digest: what a merged commit removed, read from its diff with no
//! model in the loop.
//!
//! A merge's prose can predate the change it describes, and a stale tenet
//! produces stale prose that then reads as support for it. The diff cannot
//! drift that way, so a merged issue is judged against its digest first. The
//! digest also names the retired vocabulary ([`MergeDigest::terms`]): the
//! stems of deleted files that no file the merge added or modified carries,
//! and the definitions and settings keys the merge removed without adding
//! back. A tenet whose text
//! names one of them is judged against the merge whatever its similarity to
//! the merge's prose, because the deleted name is itself the evidence.

use std::collections::{HashMap, HashSet};
use std::sync::LazyLock;

use regex::Regex;
use serde::Serialize;

use super::anchors::TreeFacts;

/// A term with fewer letters and digits than this is not matched: short names
/// collide with ordinary words.
pub const MIN_TERM_CHARS: usize = 5;

/// File stems and names too generic to identify a mechanism. A stem here never
/// becomes a term, and a `mod` or `index` file is named by its directory.
pub const GENERIC_STEMS: &[&str] = &[
    "mod", "lib", "main", "index", "types", "tests", "utils", "helpers", "common", "config",
    "settings", "handlers", "read", "write",
];

/// A file the merge deleted.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DeletedFile {
    pub path: String,
    pub removed_lines: i32,
}

/// One retired name, and where in the diff it came from.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct Term {
    /// The name as the diff spells it: a file stem, an identifier, or a key.
    pub text: String,
    /// The deleted files whose stem this is.
    pub deleted_files: Vec<String>,
    /// The removed definitions and keys spelled this way.
    pub removed_symbols: Vec<String>,
    /// The lowercase words a text must carry as one consecutive run.
    #[serde(skip)]
    words: Vec<String>,
}

impl Term {
    /// Whether `text_words` (from [`words`]) carries this term as a whole word
    /// or identifier.
    pub fn found_in(&self, text_words: &[String]) -> bool {
        !self.words.is_empty()
            && text_words
                .windows(self.words.len())
                .any(|window| window == self.words.as_slice())
    }
}

/// What a merged commit deleted, removed, and touched.
#[derive(Debug, Clone, Default, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct MergeDigest {
    pub deleted_files: Vec<DeletedFile>,
    /// Definitions on removed lines that no added line defines again.
    pub removed_symbols: Vec<String>,
    /// Compound keys removed from configuration, settings and contract files
    /// that no added line carries again.
    pub removed_keys: Vec<String>,
    /// Every other path the merge touched: added, renamed or modified.
    pub modified_paths: Vec<String>,
    /// Deleted files whose lines mostly reappear in a file the patch adds:
    /// moved, not retired.
    pub renamed: Vec<Renamed>,
    /// What the merged tree still holds, once [`MergeDigest::settle`] has
    /// read it.
    #[serde(skip)]
    pub tree: Option<TreeFacts>,
    terms: Vec<Term>,
}

/// A deleted file and the added file most of its lines moved to.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct Renamed {
    pub from: String,
    pub to: String,
}

/// The share of a deleted file's distinct lines (of the larger of the two
/// files) an added file must carry for the pair to read as a rename; git's
/// own default.
const RENAME_SIMILARITY: f64 = 0.5;

impl MergeDigest {
    /// Read a `git diff` patch rendered without rename detection.
    ///
    /// A deleted file most of whose lines a file the patch adds carries is a
    /// rename ([`Self::renamed`]). A deleted file whose stem a file this same
    /// patch adds or modifies carries moved rather than retired: a move always
    /// touches its destination. A file elsewhere in the tree that merely
    /// shares the name and that the merge left alone is unrelated
    /// (`security/.../rotation.rs` says nothing about a deleted
    /// `execution/gates/rotation.rs`), so stems never consult the tree.
    pub fn from_patch(patch: &str) -> Self {
        let changes = cairn_vcs::jj::parse_git_patch(patch);
        let lines = scan(patch);

        let mut digest = MergeDigest::default();
        for change in &changes {
            if change.status == "deleted" {
                digest.deleted_files.push(DeletedFile {
                    path: change.path.clone(),
                    removed_lines: change.deletions,
                });
            } else {
                digest.modified_paths.push(change.path.clone());
            }
        }

        let deleted: HashSet<String> = digest
            .deleted_files
            .iter()
            .map(|file| file.path.clone())
            .collect();
        let added: HashSet<&str> = changes
            .iter()
            .filter(|change| change.status == "added")
            .map(|change| change.path.as_str())
            .collect();
        let mut old_lines: HashMap<&str, HashSet<&str>> = HashMap::new();
        let mut new_lines: HashMap<&str, HashSet<&str>> = HashMap::new();
        for line in &lines {
            let text = line.text.trim();
            if text.is_empty() {
                continue;
            }
            if !line.added && deleted.contains(&line.path) {
                old_lines
                    .entry(line.path.as_str())
                    .or_default()
                    .insert(text);
            } else if line.added && added.contains(line.path.as_str()) {
                new_lines
                    .entry(line.path.as_str())
                    .or_default()
                    .insert(text);
            }
        }
        let mut renamed = Vec::new();
        digest.deleted_files.retain(|file| {
            let Some(old) = old_lines.get(file.path.as_str()) else {
                return true;
            };
            let best = new_lines
                .iter()
                .map(|(path, new)| {
                    let common = old.intersection(new).count();
                    (common as f64 / old.len().max(new.len()) as f64, *path)
                })
                .max_by(|a, b| a.0.total_cmp(&b.0).then_with(|| b.1.cmp(a.1)));
            match best {
                Some((similarity, to)) if similarity >= RENAME_SIMILARITY => {
                    renamed.push(Renamed {
                        from: file.path.clone(),
                        to: to.to_string(),
                    });
                    false
                }
                _ => true,
            }
        });
        digest.renamed = renamed;

        let mut added_defs = HashSet::new();
        let mut added_tokens = HashSet::new();
        for line in lines.iter().filter(|line| line.added) {
            if let Some(name) = definition(&line.path, &line.text) {
                added_defs.insert(name.to_string());
            }
            for token in IDENTIFIER.find_iter(&line.text) {
                added_tokens.insert(token.as_str().to_string());
            }
        }
        let mut seen_symbols = HashSet::new();
        let mut seen_keys = HashSet::new();
        for line in lines.iter().filter(|line| !line.added) {
            let (path, text) = (line.path.as_str(), line.text.as_str());
            if !is_test_path(path) && !line.after_test_attribute {
                if let Some(name) = definition(path, text) {
                    if !added_defs.contains(name) && seen_symbols.insert(name.to_string()) {
                        digest.removed_symbols.push(name.to_string());
                    }
                }
            }
            for key in keys(path, text) {
                if words(key).len() >= 2
                    && !added_tokens.contains(key)
                    && seen_keys.insert(key.to_string())
                {
                    digest.removed_keys.push(key.to_string());
                }
            }
        }

        digest.build_terms();
        digest
    }

    /// The removed definitions and keys, for [`TreeFacts::scan`].
    pub fn removed_names(&self) -> impl Iterator<Item = &String> {
        self.removed_symbols.iter().chain(&self.removed_keys)
    }

    /// The family keys of the removed names of two or more words, for
    /// [`TreeFacts::scan`].
    pub fn removed_families(&self) -> HashSet<String> {
        self.removed_names()
            .filter(|name| words(name).len() >= 2)
            .map(|name| family_key(name))
            .collect()
    }

    /// Read against the merged tree: a removed definition or key that still
    /// occurs anywhere in it (another definition, a use, a config entry)
    /// retired nothing and leaves the terms, and so does one whose words
    /// still run together inside another identifier (`MergeCatchUp` folded
    /// away while `MERGE_CATCH_UP_REFUSAL` stays): the mechanism it named
    /// lives on under a related name. The tree stays on the digest so the
    /// judge can be told which of a tenet's anchors it holds.
    pub fn settle(&mut self, tree: TreeFacts) {
        let survives = |name: &String| {
            tree.holds(name) || (words(name).len() >= 2 && tree.holds_family(&family_key(name)))
        };
        self.removed_symbols.retain(|name| !survives(name));
        self.removed_keys.retain(|name| !survives(name));
        self.tree = Some(tree);
        self.build_terms();
    }

    fn build_terms(&mut self) {
        let mut terms: Vec<Term> = Vec::new();
        let mut add = |text: &str, file: Option<&str>, symbol: Option<&str>| {
            let words = words(text);
            let letters: usize = words.iter().map(|word| word.len()).sum();
            if letters < MIN_TERM_CHARS
                || (words.len() == 1 && GENERIC_STEMS.contains(&words[0].as_str()))
            {
                return;
            }
            let term = match terms.iter_mut().find(|term| term.words == words) {
                Some(term) => term,
                None => {
                    terms.push(Term {
                        text: text.to_string(),
                        deleted_files: Vec::new(),
                        removed_symbols: Vec::new(),
                        words,
                    });
                    terms.last_mut().expect("just pushed")
                }
            };
            if let Some(file) = file {
                if !term.deleted_files.iter().any(|known| known == file) {
                    term.deleted_files.push(file.to_string());
                }
            }
            if let Some(symbol) = symbol {
                if !term.removed_symbols.iter().any(|known| known == symbol) {
                    term.removed_symbols.push(symbol.to_string());
                }
            }
        };
        let touched_stems: HashSet<String> = self
            .modified_paths
            .iter()
            .map(|path| stem_of(path).to_lowercase())
            .collect();
        for file in &self.deleted_files {
            let stem = stem_of(&file.path);
            if !stem.is_empty() && !touched_stems.contains(&stem.to_lowercase()) {
                add(&stem, Some(&file.path), None);
            }
        }
        for name in self.removed_symbols.iter().chain(&self.removed_keys) {
            add(name, None, Some(name));
        }
        self.terms = terms;
    }

    /// The retired vocabulary: deleted stems the merge carried into no
    /// other file, and removed definitions and keys.
    pub fn terms(&self) -> &[Term] {
        &self.terms
    }

    /// The terms `text` names as a whole word or identifier, case-insensitive.
    pub fn terms_in(&self, text: &str) -> Vec<&Term> {
        let text_words = words(text);
        self.terms
            .iter()
            .filter(|term| term.found_in(&text_words))
            .collect()
    }

    /// Whether the merge removed nothing: no deleted file and no removed
    /// definition or key.
    pub fn removes_nothing(&self) -> bool {
        self.deleted_files.is_empty()
            && self.removed_symbols.is_empty()
            && self.removed_keys.is_empty()
    }

    /// The digest as the judge reads it, within `max` characters: deleted
    /// files with their removed line counts, then removed definitions and
    /// keys, then the other paths. What does not fit is dropped from the end,
    /// with a count of what was left out.
    pub fn render(&self, max: usize) -> String {
        let mut sections: Vec<(String, Vec<String>, &str)> = Vec::new();
        if !self.deleted_files.is_empty() {
            sections.push((
                format!("Deleted files ({}):", self.deleted_files.len()),
                self.deleted_files
                    .iter()
                    .map(|file| format!("- {} (\u{2212}{} lines)", file.path, file.removed_lines))
                    .collect(),
                "\n",
            ));
        }
        if !self.renamed.is_empty() {
            sections.push((
                format!("Renamed files, not deleted ({}):", self.renamed.len()),
                self.renamed
                    .iter()
                    .map(|renamed| format!("- {} → {}", renamed.from, renamed.to))
                    .collect(),
                "\n",
            ));
        }
        for (label, items) in [
            ("Removed definitions", &self.removed_symbols),
            ("Removed settings and contract keys", &self.removed_keys),
            ("Modified files", &self.modified_paths),
        ] {
            if !items.is_empty() {
                sections.push((format!("{label} ({}):", items.len()), items.clone(), ", "));
            }
        }
        if sections.is_empty() {
            return "The merge changed no file.".to_string();
        }

        let total: usize = sections.iter().map(|(_, items, _)| items.len()).sum();
        let mut out = String::new();
        let mut shown = 0;
        // Room kept for the closing count of what was left out.
        let reserve = 48;
        'sections: for (header, items, separator) in &sections {
            let opening = if out.is_empty() {
                header.clone()
            } else {
                format!("\n{header}")
            };
            if out.chars().count() + opening.chars().count() + reserve > max {
                break;
            }
            out.push_str(&opening);
            for (index, item) in items.iter().enumerate() {
                let joint = if *separator == "\n" || index == 0 {
                    "\n"
                } else {
                    separator
                };
                let piece = format!("{joint}{item}");
                if out.chars().count() + piece.chars().count() + reserve > max {
                    break 'sections;
                }
                out.push_str(&piece);
                shown += 1;
            }
        }
        if shown < total {
            out.push_str(&format!("\n(\u{2026} {} more not shown)", total - shown));
        }
        out
    }
}

/// The digest of `commit` in the object store at `objects`: its patch
/// against its first parent, settled against its tree, which is also asked
/// about `anchors` (see [`super::anchors::needles`]). Synchronous: call it on the
/// blocking pool.
pub fn digest_at(
    objects: &std::path::Path,
    commit: &str,
    anchors: &HashSet<String>,
) -> Result<MergeDigest, String> {
    let store = cairn_codec::objects::ObjectStore::new(objects, None)?;
    let patch = cairn_codec::diff::render_commit_diff(&store, commit)?;
    let mut digest = MergeDigest::from_patch(&patch);
    let mut needles = anchors.clone();
    needles.extend(digest.removed_names().cloned());
    let tree = TreeFacts::scan(&store, commit, &needles, &digest.removed_families())?;
    digest.settle(tree);
    Ok(digest)
}

/// One changed line of a patch, with the path its file block names.
struct PatchLine {
    path: String,
    text: String,
    added: bool,
    /// The line before it in the hunk is a test attribute (`#[test]`,
    /// `#[tokio::test]`): a definition here is a test, not a mechanism.
    after_test_attribute: bool,
}

/// Every added and removed line of `patch`, by file. Lines are read only
/// inside hunks, so a removed line that itself starts with `--` is never
/// mistaken for a file header.
fn scan(patch: &str) -> Vec<PatchLine> {
    let mut out = Vec::new();
    let mut path = String::new();
    let mut old_path = String::new();
    let mut in_hunk = false;
    let mut previous = String::new();
    for line in patch.lines() {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            in_hunk = false;
            previous.clear();
            let (old, new) = split_git_header(rest);
            old_path = old;
            path = new;
            continue;
        }
        if !in_hunk {
            if line.starts_with("@@") {
                in_hunk = true;
            } else if line == "+++ /dev/null" {
                path = old_path.clone();
            }
            continue;
        }
        if line.starts_with("@@") {
            previous.clear();
            continue;
        }
        let after_test_attribute = {
            let previous = previous.trim_start();
            previous.starts_with("#[") && previous.contains("test")
        };
        let (text, added) = if let Some(text) = line.strip_prefix('+') {
            (text, Some(true))
        } else if let Some(text) = line.strip_prefix('-') {
            (text, Some(false))
        } else if let Some(text) = line.strip_prefix(' ') {
            (text, None)
        } else {
            continue;
        };
        if let Some(added) = added {
            out.push(PatchLine {
                path: path.clone(),
                text: text.to_string(),
                added,
                after_test_attribute,
            });
        }
        if !text.trim().is_empty() {
            previous = text.to_string();
        }
    }
    out
}

/// The `a/` and `b/` paths of a `diff --git a/X b/Y` header.
fn split_git_header(rest: &str) -> (String, String) {
    let rest = rest.trim();
    if let Some(index) = rest.find(" b/") {
        let old = rest[..index].trim_start_matches("a/").trim_matches('"');
        let new = rest[index + 3..].trim_matches('"');
        return (old.to_string(), new.to_string());
    }
    (rest.to_string(), rest.to_string())
}

static RUST_DEF: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r#"^\s*(?:pub(?:\([^)]*\))?\s+)?(?:(?:async|unsafe|const|default|extern(?:\s+"[^"]*")?)\s+)*(?:fn|struct|enum|trait|const|static(?:\s+mut)?|mod|type|union)\s+([A-Za-z_][A-Za-z0-9_]*)"#,
    )
    .expect("valid Rust definition pattern")
});

/// A TypeScript definition at the top of a module or exported: an indented
/// `const` is a local, not a mechanism.
static TS_DEF: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(?:export\s+(?:default\s+)?|\s*export\s+(?:default\s+)?)?(?:declare\s+)?(?:abstract\s+)?(?:async\s+)?(?:function\*?|class|interface|type|const|enum)\s+([A-Za-z_$][A-Za-z0-9_$]*)",
    )
    .expect("valid TypeScript definition pattern")
});

static YAML_KEY: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"^\s*-?\s*"?([A-Za-z_][A-Za-z0-9_]*)"?\s*[:=]"#).expect("valid key pattern")
});

static QUOTED_KEY: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r#""([A-Za-z_][A-Za-z0-9_]*)"\s*:"#).expect("valid key pattern"));

static QUOTED_NAME: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#""([A-Za-z_][A-Za-z0-9_]*)""#).expect("valid quoted-name pattern")
});

static IDENTIFIER: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"[A-Za-z_$][A-Za-z0-9_$]*").expect("valid identifier pattern"));

fn extension(path: &str) -> &str {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.rsplit_once('.').map(|(_, ext)| ext).unwrap_or("")
}

/// The name a removed or added line defines, for Rust and TypeScript files.
fn definition<'a>(path: &str, line: &'a str) -> Option<&'a str> {
    let pattern = match extension(path) {
        "rs" => &*RUST_DEF,
        "ts" | "tsx" | "mts" | "cts" | "js" | "jsx" | "mjs" => &*TS_DEF,
        _ => return None,
    };
    pattern
        .captures(line)
        .and_then(|captures| captures.get(1))
        .map(|name| name.as_str())
}

fn is_lockfile(path: &str) -> bool {
    let name = path.rsplit('/').next().unwrap_or(path).to_lowercase();
    name.ends_with(".lock") || name.ends_with("-lock.json") || name.ends_with("lock.yaml")
}

/// The keys a removed line of a configuration, settings or contract file
/// names.
fn keys<'a>(path: &str, line: &'a str) -> Vec<&'a str> {
    if is_lockfile(path) {
        return Vec::new();
    }
    let lower = path.to_lowercase();
    let pattern = match extension(path) {
        "yaml" | "yml" | "toml" => &*YAML_KEY,
        "json" | "jsonc" => &*QUOTED_KEY,
        _ if lower.contains("settings") || lower.contains("contract") => &*QUOTED_NAME,
        _ => return Vec::new(),
    };
    pattern
        .captures_iter(line)
        .filter_map(|captures| captures.get(1))
        .map(|name| name.as_str())
        .collect()
}

fn is_test_path(path: &str) -> bool {
    let lower = path.to_lowercase();
    let stem = stem_name(&lower);
    lower.contains("/tests/")
        || lower.contains("/__tests__/")
        || stem.ends_with("_test")
        || stem.ends_with("_tests")
        || lower.contains(".test.")
        || lower.contains(".spec.")
        || stem == "tests"
}

/// A file name up to its first dot.
fn stem_name(path: &str) -> &str {
    let name = path.rsplit('/').next().unwrap_or(path);
    name.split('.').next().unwrap_or(name)
}

/// The stem a file is known by: its name up to the first dot, without a
/// `_tests`/`_test` suffix. A `mod`, `index`, `lib` or `main` file is named by
/// its directory, since that is the module it holds.
pub fn stem_of(path: &str) -> String {
    let path = path.trim_matches('/');
    let mut stem = stem_name(path);
    for suffix in ["_tests", "_test", "-tests", "-test", "_spec"] {
        if let Some(trimmed) = stem.strip_suffix(suffix) {
            if !trimmed.is_empty() {
                stem = trimmed;
                break;
            }
        }
    }
    if matches!(stem, "mod" | "index" | "lib" | "main") {
        let mut parts = path.rsplit('/');
        parts.next();
        if let Some(directory) = parts.next() {
            return directory.to_string();
        }
    }
    stem.to_string()
}

/// The identifiers `text` writes, verbatim and case-sensitive.
pub fn identifiers(text: &str) -> HashSet<&str> {
    IDENTIFIER
        .find_iter(text)
        .map(|found| found.as_str())
        .collect()
}

/// A removed name's family key: its words run together, as
/// [`TreeFacts::scan`] matches them inside any identifier, so `MergeCatchUp`
/// finds `MERGE_CATCH_UP_REFUSAL`.
pub fn family_key(name: &str) -> String {
    words(name).concat()
}

/// `text` as lowercase words: split at anything that is not a letter or a
/// digit, and at camelCase boundaries, so `queue_lane_turns`, `queueLaneTurns`
/// and "queue lane turns" all read as the same three words.
pub fn words(text: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut current = String::new();
    let chars: Vec<char> = text.chars().collect();
    for (index, &ch) in chars.iter().enumerate() {
        if !ch.is_alphanumeric() {
            if !current.is_empty() {
                out.push(std::mem::take(&mut current));
            }
            continue;
        }
        if ch.is_uppercase() && !current.is_empty() {
            let previous = chars[index - 1];
            let next_lower = chars.get(index + 1).is_some_and(|next| next.is_lowercase());
            if previous.is_lowercase()
                || previous.is_ascii_digit()
                || (previous.is_uppercase() && next_lower)
            {
                out.push(std::mem::take(&mut current));
            }
        }
        current.extend(ch.to_lowercase());
    }
    if !current.is_empty() {
        out.push(current);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATCH: &str = "\
diff --git a/src/execution/gates/rotation.rs b/src/execution/gates/rotation.rs
deleted file mode 100644
index 1111111..0000000
--- a/src/execution/gates/rotation.rs
+++ /dev/null
@@ -1,4 +0,0 @@
-pub(crate) struct RotationCursor {
-    next: usize,
-}
-pub fn release_in_turn() {}
diff --git a/src/execution/gates/rotation_tests.rs b/src/execution/gates/rotation_tests.rs
deleted file mode 100644
index 2222222..0000000
--- a/src/execution/gates/rotation_tests.rs
+++ /dev/null
@@ -1,2 +0,0 @@
-fn rotation_releases_each_thread_in_turn() {}
--- a SQL-looking removed line
diff --git a/src/execution/gates/caps.rs b/src/execution/gates/caps.rs
index 3333333..4444444 100644
--- a/src/execution/gates/caps.rs
+++ b/src/execution/gates/caps.rs
@@ -1,3 +1,3 @@
-pub fn fleet_cap() -> usize { 4 }
-pub fn thread_cap() -> usize { 2 }
+pub fn fleet_cap() -> usize { 6 }
diff --git a/src/settings/catalog.rs b/src/settings/catalog.rs
index 5555555..6666666 100644
--- a/src/settings/catalog.rs
+++ b/src/settings/catalog.rs
@@ -1,2 +1,1 @@
-    key: \"maxOpenChildrenPerThread\",
     key: \"fleetCap\",
diff --git a/src/execution/queue.rs b/src/execution/queue.rs
deleted file mode 100644
index 7777777..0000000
--- a/src/execution/queue.rs
+++ /dev/null
@@ -1 +0,0 @@
-fn moved() {}
diff --git a/src/execution/lib.rs b/src/execution/lib.rs
deleted file mode 100644
index 8888888..0000000
--- a/src/execution/lib.rs
+++ /dev/null
@@ -1 +0,0 @@
-mod x;
diff --git a/src/new_place.rs b/src/new_place.rs
new file mode 100644
index 0000000..9999999
--- /dev/null
+++ b/src/new_place.rs
@@ -0,0 +1 @@
+pub fn release_in_turn() {}
diff --git a/src/other/queue.rs b/src/other/queue.rs
new file mode 100644
index 0000000..aaaaaaa
--- /dev/null
+++ b/src/other/queue.rs
@@ -0,0 +1 @@
+fn moved() {}
";

    fn digest() -> MergeDigest {
        // The patch adds `src/other/queue.rs` as it deletes
        // `src/execution/queue.rs`: a move, which retires nothing.
        MergeDigest::from_patch(PATCH)
    }

    fn term_texts(digest: &MergeDigest) -> Vec<&str> {
        digest
            .terms()
            .iter()
            .map(|term| term.text.as_str())
            .collect()
    }

    #[test]
    fn a_deleted_file_with_no_surviving_stem_is_a_term_once() {
        let digest = digest();
        let paths: Vec<_> = digest
            .deleted_files
            .iter()
            .map(|file| (file.path.as_str(), file.removed_lines))
            .collect();
        assert_eq!(
            paths,
            [
                ("src/execution/gates/rotation.rs", 4),
                ("src/execution/gates/rotation_tests.rs", 2),
                ("src/execution/lib.rs", 1),
            ]
        );
        assert_eq!(
            digest.renamed,
            [Renamed {
                from: "src/execution/queue.rs".into(),
                to: "src/other/queue.rs".into(),
            }],
            "its lines moved to a file the patch adds"
        );
        let rotation = digest
            .terms()
            .iter()
            .find(|term| term.text == "rotation")
            .expect("rotation is retired");
        assert_eq!(
            rotation.deleted_files,
            [
                "src/execution/gates/rotation.rs",
                "src/execution/gates/rotation_tests.rs"
            ],
            "a stem and its _tests file are one term"
        );
        let texts = term_texts(&digest);
        assert!(
            !texts.contains(&"queue"),
            "a stem the patch adds back moved: {texts:?}"
        );
        // `lib.rs` is named by its directory.
        assert!(texts.contains(&"execution"), "{texts:?}");
    }

    #[test]
    fn a_removed_name_the_merged_tree_still_holds_retires_nothing() {
        let mut digest = digest();
        assert!(digest
            .removed_keys
            .contains(&"maxOpenChildrenPerThread".to_string()));
        let still = ["maxOpenChildrenPerThread".to_string()];
        let mut exact = digest.clone();
        exact.settle(TreeFacts::new(still.into_iter().collect(), HashSet::new()));
        assert!(exact.removed_keys.is_empty());
        // Its words still run together inside another identifier.
        let family = [family_key("maxOpenChildrenPerThread")];
        digest.settle(TreeFacts::new(HashSet::new(), family.into_iter().collect()));
        assert!(digest.removed_keys.is_empty());
        assert!(!term_texts(&digest).contains(&"maxOpenChildrenPerThread"));
        assert!(
            term_texts(&digest).contains(&"rotation"),
            "a deleted file's stem is not a tree lookup"
        );
    }

    #[test]
    fn a_removed_test_is_not_a_retired_name() {
        let patch = "\
diff --git a/src/queue.rs b/src/queue.rs
index 1111111..2222222 100644
--- a/src/queue.rs
+++ b/src/queue.rs
@@ -1,6 +1,1 @@
 pub fn kept() {}
-pub fn release_rotation() {}
-    #[tokio::test]
-    async fn rotation_releases_each_thread_in_turn() {}
-    #[test]
-    fn rotation_survives_a_restart() {}
";
        let digest = MergeDigest::from_patch(patch);
        assert_eq!(digest.removed_symbols, ["release_rotation"]);
    }

    #[test]
    fn a_symbol_defined_again_elsewhere_is_not_removed() {
        let digest = digest();
        assert!(digest
            .removed_symbols
            .contains(&"RotationCursor".to_string()));
        assert!(digest.removed_symbols.contains(&"thread_cap".to_string()));
        assert!(
            !digest
                .removed_symbols
                .contains(&"release_in_turn".to_string()),
            "added in another file: {:?}",
            digest.removed_symbols
        );
        assert!(
            !digest.removed_symbols.contains(&"fleet_cap".to_string()),
            "redefined in place"
        );
        assert!(
            !digest
                .removed_symbols
                .contains(&"rotation_releases_each_thread_in_turn".to_string()),
            "a test's name is not a mechanism"
        );
    }

    #[test]
    fn a_removed_settings_key_is_captured_with_its_words() {
        let digest = digest();
        assert_eq!(digest.removed_keys, ["maxOpenChildrenPerThread"]);
        assert!(digest
            .terms_in("Each thread keeps max open children per thread at two.")
            .iter()
            .any(|term| term.text == "maxOpenChildrenPerThread"));
        assert!(digest
            .terms_in("`maxOpenChildrenPerThread` bounds a thread")
            .iter()
            .any(|term| term.text == "maxOpenChildrenPerThread"));
    }

    #[test]
    fn generic_and_short_stems_are_not_terms() {
        let patch = "\
diff --git a/src/a/utils.rs b/src/a/utils.rs
deleted file mode 100644
--- a/src/a/utils.rs
+++ /dev/null
@@ -1 +0,0 @@
-fn x() {}
diff --git a/src/a/cap.rs b/src/a/cap.rs
deleted file mode 100644
--- a/src/a/cap.rs
+++ /dev/null
@@ -1 +0,0 @@
-const KNN_K: usize = 5;
";
        let digest = MergeDigest::from_patch(patch);
        assert!(digest.terms().is_empty(), "{:?}", term_texts(&digest));
    }

    #[test]
    fn terms_match_whole_words_only() {
        let digest = digest();
        let hit = |text: &str| {
            digest
                .terms_in(text)
                .iter()
                .any(|term| term.text == "rotation")
        };
        assert!(hit("The fleet queue releases threads in rotation."));
        assert!(hit("See execution/gates/rotation.rs for the cursor."));
        assert!(hit("ROTATION between threads"));
        assert!(!hit("Rotations of keys are monthly."));
        assert!(!hit("keyrotation is unrelated"));
    }

    #[test]
    fn render_lists_deletions_first_and_truncates_from_the_end() {
        let digest = digest();
        let full = digest.render(10_000);
        assert!(
            full.starts_with(
                "Deleted files (3):\n- src/execution/gates/rotation.rs (\u{2212}4 lines)"
            ),
            "{full}"
        );
        let deleted = full.find("Deleted files").unwrap();
        let symbols = full.find("Removed definitions").unwrap();
        let keys = full.find("Removed settings and contract keys").unwrap();
        let modified = full.find("Modified files").unwrap();
        assert!(
            deleted < symbols && symbols < keys && keys < modified,
            "{full}"
        );
        assert!(!full.contains("more not shown"));

        let short = digest.render(160);
        assert!(short.chars().count() <= 160, "{short}");
        assert!(short.starts_with("Deleted files (3):"), "{short}");
        assert!(short.contains("more not shown"), "{short}");
        assert!(!short.contains("Modified files"), "{short}");
    }

    #[test]
    fn words_split_identifiers_and_prose_alike() {
        assert_eq!(words("queue_lane_turns"), ["queue", "lane", "turns"]);
        assert_eq!(
            words("maxOpenChildrenPerThread"),
            ["max", "open", "children", "per", "thread"]
        );
        assert_eq!(words("HTTPServer v2"), ["http", "server", "v2"]);
        assert_eq!(words("Queue lane, turns!"), ["queue", "lane", "turns"]);
    }

    #[test]
    fn stems_drop_test_suffixes_and_name_module_files_by_directory() {
        assert_eq!(stem_of("a/gates/rotation_tests.rs"), "rotation");
        assert_eq!(stem_of("a/gates/rotation.rs"), "rotation");
        assert_eq!(stem_of("ui/src/queue.test.ts"), "queue");
        assert_eq!(stem_of("a/rotation/mod.rs"), "rotation");
        assert_eq!(stem_of("web/lanes/index.tsx"), "lanes");
    }
}
