//! Runner selection: whether a branch can be previewed on the runner built
//! from main, or needs a `cairn-orch` built from itself.
//!
//! A branch is UI-only when its diff against the merge-base with the main
//! runner's commit touches no backend-owned path ([`BACKEND_OWNED`]). The list
//! lives here because the selector is its only reader, and because the running
//! orchestrator is main's build, a branch cannot reclassify itself by editing
//! it.
//!
//! The shared main binary is keyed by [`backend_tree_key`], a digest of the
//! tree ids of those paths, so a commit on main that changes only the UI never
//! rebuilds it.

use cairn_codec::objects::{ObjectReadLimits, ObjectStore, TreeEntryKind};
use sha2::{Digest, Sha256};

/// What a built `cairn-orch` carries: `src-tauri/` (the Rust and every resource
/// it bundles), the SDK and harness packages it stages, and each file outside
/// them that its build reads. cairn-core's build script compiles the frontend's
/// action manifest; the rest are `include_str!`ed by production code, and
/// `every_file_rust_embeds_from_outside_src_tauri_is_backend_owned` fails when
/// one is missing.
pub const BACKEND_OWNED: BackendOwnedPaths = BackendOwnedPaths {
    prefixes: &["src-tauri/", "packages/sdk/", "packages/harness/"],
    files: &[
        "packages/ui/src/actions/definitions.ts",
        "packages/ui/src/actions/types.ts",
        "packages/runtime-files.json",
        "scripts/cache-wrapper.sh",
        "scripts/check-runner-isolation.sh",
        "scripts/check-runner-isolation.ps1",
        "scripts/db-census-clone.c",
        "scripts/db-census-window.ts",
        "scripts/setup-self-hosted-runner-linux.sh",
        "scripts/setup-self-hosted-runner-macos.sh",
        "scripts/setup-self-hosted-runner-windows.ps1",
        "scripts/lib/runner-isolation.sh",
        "scripts/lib/runner-isolation.ps1",
        "scripts/lib/package-cache.sh",
        "scripts/lib/fence-violation-stream.sudoers-command",
        "scripts/lib/volume-discard.sudoers-command",
    ],
};

/// Repository paths a built runner carries.
#[derive(Debug, Clone, Copy)]
pub struct BackendOwnedPaths {
    /// Directory prefixes, each ending in `/`.
    prefixes: &'static [&'static str],
    /// Individual files outside those prefixes.
    files: &'static [&'static str],
}

impl BackendOwnedPaths {
    /// The list this binary was built with.
    pub fn shipped() -> &'static Self {
        &BACKEND_OWNED
    }

    /// Whether a built runner carries `path` (repository-relative, `/`-separated).
    pub fn owns(&self, path: &str) -> bool {
        self.prefixes
            .iter()
            .any(|prefix| path == &prefix[..prefix.len() - 1] || path.starts_with(prefix))
            || self.files.contains(&path)
    }

    /// The changed paths a built runner carries, sorted.
    pub fn backend_changes<'a>(&self, changed: impl IntoIterator<Item = &'a str>) -> Vec<String> {
        let mut owned: Vec<String> = changed
            .into_iter()
            .filter(|path| self.owns(path))
            .map(str::to_string)
            .collect();
        owned.sort();
        owned.dedup();
        owned
    }

    /// Every listed path, prefixes without their trailing `/`.
    fn roots(&self) -> impl Iterator<Item = &str> {
        self.prefixes
            .iter()
            .map(|prefix| &prefix[..prefix.len() - 1])
            .chain(self.files.iter().copied())
    }
}

/// Which runner a branch's preview talks to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RunnerChoice {
    /// The one runner built from main, shared by every UI-only preview.
    Shared,
    /// A runner built from the branch, because it changes these backend paths.
    Branch { backend_changes: Vec<String> },
}

impl RunnerChoice {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Shared => "shared",
            Self::Branch { .. } => "branch",
        }
    }
}

/// Choose a runner from the paths a branch changed since its merge-base with
/// the main runner's commit.
pub fn select_runner<'a>(changed: impl IntoIterator<Item = &'a str>) -> RunnerChoice {
    let backend_changes = BackendOwnedPaths::shipped().backend_changes(changed);
    if backend_changes.is_empty() {
        RunnerChoice::Shared
    } else {
        RunnerChoice::Branch { backend_changes }
    }
}

/// The key of the shared main binary built at `commit`: a digest over the
/// object id of every backend-owned path at that commit (`absent` for a path
/// the commit lacks). Two commits with the same backend trees share a key, and
/// so share one build.
pub fn backend_tree_key(store: &ObjectStore, commit: &str) -> Result<String, String> {
    tree_key_over(BackendOwnedPaths::shipped().roots(), store, commit)
}

/// The paths a preview's screenshots depict: the frontend Vite serves.
pub use crate::config::project_settings::PREVIEW_UI_TREE as UI_TREE;

/// The UI-tree hash of `commit`: [`tree_key_over`] the [`UI_TREE`]. A preview's
/// screenshots are taken once per hash, and the hash a capture was taken at
/// says whether it shows the head's UI, so a commit that changes only the
/// backend neither retakes them nor makes them stale.
pub fn ui_tree_hash(store: &ObjectStore, commit: &str) -> Result<String, String> {
    tree_key_over(UI_TREE.iter().copied(), store, commit)
}

/// A digest over the object id of each of `roots` at `commit`, `absent` for a
/// path the commit lacks. Equal for two commits exactly when every root's tree
/// (or file) is identical in both.
pub fn tree_key_over<'a>(
    roots: impl IntoIterator<Item = &'a str>,
    store: &ObjectStore,
    commit: &str,
) -> Result<String, String> {
    let limits = ObjectReadLimits::default();
    let root = store
        .commit_root_tree(commit, &limits)
        .map_err(|error| format!("reading the root tree of {commit}: {error}"))?;
    let mut hasher = Sha256::new();
    for path in roots {
        let oid = path_object_id(store, &root, path, &limits)?;
        hasher.update(path.as_bytes());
        hasher.update([0]);
        hasher.update(oid.as_deref().unwrap_or("absent").as_bytes());
        hasher.update(b"\n");
    }
    Ok(format!("{:x}", hasher.finalize()))
}

/// Whether `commit`'s tree has an entry at `path`: a fact about the commit,
/// whatever any checkout of it holds.
pub fn commit_has_path(store: &ObjectStore, commit: &str, path: &str) -> Result<bool, String> {
    let limits = ObjectReadLimits::default();
    let root = store
        .commit_root_tree(commit, &limits)
        .map_err(|error| format!("reading the root tree of {commit}: {error}"))?;
    Ok(path_object_id(store, &root, path, &limits)?.is_some())
}

/// The object id at `path` beneath `root`, or `None` when the tree has no such
/// entry.
fn path_object_id(
    store: &ObjectStore,
    root: &str,
    path: &str,
    limits: &ObjectReadLimits,
) -> Result<Option<String>, String> {
    let mut tree = root.to_string();
    let mut components = path.split('/').filter(|part| !part.is_empty()).peekable();
    while let Some(component) = components.next() {
        let entries = store
            .tree_entries(&tree, limits)
            .map_err(|error| format!("reading the tree above {path}: {error}"))?;
        let Some(entry) = entries.into_iter().find(|entry| entry.name == component) else {
            return Ok(None);
        };
        if components.peek().is_none() {
            return Ok(Some(entry.oid));
        }
        if entry.kind != TreeEntryKind::Tree {
            return Ok(None);
        }
        tree = entry.oid;
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_frontend_only_diff_shares_main_s_runner() {
        assert_eq!(
            select_runner([
                "src/App.tsx",
                "packages/ui/src/components/Button.tsx",
                "docs/x.md"
            ]),
            RunnerChoice::Shared
        );
    }

    #[test]
    fn a_backend_diff_builds_its_own_runner() {
        assert_eq!(
            select_runner(["src/App.tsx", "src-tauri/os/cairn-core/src/lib.rs"]),
            RunnerChoice::Branch {
                backend_changes: vec!["src-tauri/os/cairn-core/src/lib.rs".into()]
            }
        );
        for path in ["packages/sdk/src/index.ts", "packages/harness/src/agent.ts"] {
            assert_eq!(select_runner([path]).kind(), "branch", "{path}");
        }
    }

    /// cairn-core's build script compiles the frontend's action manifest into
    /// the runner, so a branch that edits it is not UI-only.
    #[test]
    fn the_frontend_action_manifest_is_backend_owned() {
        assert_eq!(
            select_runner(["packages/ui/src/actions/definitions.ts"]),
            RunnerChoice::Branch {
                backend_changes: vec!["packages/ui/src/actions/definitions.ts".into()]
            }
        );
        assert_eq!(
            select_runner(["packages/ui/src/actions/registry.ts"]),
            RunnerChoice::Shared
        );
    }

    #[test]
    fn a_prefix_matches_on_a_path_boundary() {
        let paths = BackendOwnedPaths::shipped();
        assert!(paths.prefixes.iter().all(|prefix| prefix.ends_with('/')));
        assert!(paths.owns("src-tauri"));
        assert!(!paths.owns("src-tauri-notes.md"));
        assert!(!paths.owns("packages/sdk-extras/x.ts"));
    }

    /// Every file outside `src-tauri/` that production Rust embeds must be on
    /// the list, or a branch editing it would be previewed on main's binary,
    /// which carries main's copy. Includes inside `#[cfg(test)]` items, test
    /// files and examples never reach the runner and are skipped. Build-script
    /// reads are checked by name below, since a build script's reads are code.
    ///
    /// A source scan (`scripts/lib/source-scans.ts`): it reads every crate.
    #[test]
    fn every_file_rust_embeds_from_outside_src_tauri_is_backend_owned() {
        let src_tauri = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
            .ancestors()
            .nth(2)
            .expect("cairn-core sits beneath src-tauri/os")
            .to_path_buf();
        let repo = src_tauri
            .parent()
            .expect("src-tauri has a parent")
            .to_path_buf();
        let paths = BackendOwnedPaths::shipped();
        let mut uncovered = Vec::new();
        for (embedded, by) in production_embeds(&src_tauri) {
            let Ok(relative) = embedded.strip_prefix(&repo) else {
                continue;
            };
            let relative = relative.to_string_lossy().replace('\\', "/");
            if !paths.owns(&relative) {
                uncovered.push(format!("{relative} (embedded by {})", by.display()));
            }
        }
        for read_by_a_build_script in [
            "packages/ui/src/actions/definitions.ts",
            "packages/ui/src/actions/types.ts",
            "scripts/lib/runner-isolation.sh",
        ] {
            assert!(
                repo.join(read_by_a_build_script).exists(),
                "{read_by_a_build_script} moved; update BACKEND_OWNED"
            );
            assert!(
                paths.owns(read_by_a_build_script),
                "{read_by_a_build_script}"
            );
        }
        assert!(
            uncovered.is_empty(),
            "add these to previews::select::BACKEND_OWNED:\n{}",
            uncovered.join("\n")
        );
    }

    fn production_embeds(
        src_tauri: &std::path::Path,
    ) -> Vec<(std::path::PathBuf, std::path::PathBuf)> {
        let include = regex::Regex::new(
            r#"include_(?:str|bytes)!\(\s*(concat!\(\s*env!\("CARGO_MANIFEST_DIR"\)\s*,\s*)?"([^"]+)""#,
        )
        .unwrap();
        let mut found = Vec::new();
        let mut stack = vec![src_tauri.to_path_buf()];
        while let Some(dir) = stack.pop() {
            let Ok(entries) = std::fs::read_dir(&dir) else {
                continue;
            };
            for entry in entries.flatten() {
                let path = entry.path();
                let name = entry.file_name().to_string_lossy().to_string();
                if path.is_dir() {
                    if ![
                        "target",
                        "tests",
                        "examples",
                        "benches",
                        "node_modules",
                        "gen",
                    ]
                    .contains(&name.as_str())
                        && !name.starts_with('.')
                    {
                        stack.push(path);
                    }
                    continue;
                }
                if !name.ends_with(".rs")
                    || name == "build.rs"
                    || name == "tests.rs"
                    || name.ends_with("_tests.rs")
                {
                    continue;
                }
                let Ok(text) = std::fs::read_to_string(&path) else {
                    continue;
                };
                let test_lines = test_only_lines(&text);
                for capture in include.captures_iter(&text) {
                    let whole = capture.get(0).unwrap();
                    let line = text[..whole.start()].matches('\n').count();
                    if test_lines.contains(&line) {
                        continue;
                    }
                    let relative = &capture[2];
                    let base = if capture.get(1).is_some() {
                        path.ancestors()
                            .find(|dir| dir.join("Cargo.toml").exists())
                            .unwrap()
                            .to_path_buf()
                    } else {
                        path.parent().unwrap().to_path_buf()
                    };
                    let resolved = normalize(&base.join(relative.trim_start_matches('/')));
                    if !resolved.starts_with(src_tauri) {
                        found.push((resolved, path.clone()));
                    }
                }
            }
        }
        found
    }

    /// The lines of `text` inside a `#[cfg(test)]` item: the attribute, any
    /// attributes after it, and the item up to its closing delimiter.
    fn test_only_lines(text: &str) -> std::collections::HashSet<usize> {
        let lines: Vec<&str> = text.lines().collect();
        let mut test = std::collections::HashSet::new();
        let mut index = 0;
        while index < lines.len() {
            if lines[index].trim() != "#[cfg(test)]" {
                index += 1;
                continue;
            }
            let mut end = index + 1;
            while end < lines.len() && lines[end].trim_start().starts_with("#[") {
                end += 1;
            }
            let mut depth = 0i64;
            let mut opened = false;
            while end < lines.len() {
                for character in lines[end].chars() {
                    match character {
                        '{' | '(' | '[' => {
                            depth += 1;
                            opened = true;
                        }
                        '}' | ')' | ']' => depth -= 1,
                        _ => {}
                    }
                }
                if (opened && depth <= 0) || (!opened && lines[end].trim_end().ends_with(';')) {
                    break;
                }
                end += 1;
            }
            test.extend(index..=end.min(lines.len().saturating_sub(1)));
            index = end + 1;
        }
        test
    }

    fn normalize(path: &std::path::Path) -> std::path::PathBuf {
        let mut out = std::path::PathBuf::new();
        for component in path.components() {
            match component {
                std::path::Component::ParentDir => {
                    out.pop();
                }
                std::path::Component::CurDir => {}
                other => out.push(other),
            }
        }
        out
    }
}
