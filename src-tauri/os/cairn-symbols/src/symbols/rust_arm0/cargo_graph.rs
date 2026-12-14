//! Pure Cargo workspace layout and dependency graph parser.
//!
//! Operates exclusively on injected `(path, Cargo.toml)` pairs — zero filesystem
//! or git I/O — so callers can feed snapshots directly from a git object store.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

/// One Cargo crate discovered in a workspace snapshot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CrateInfo {
    /// Normalized Rust identifier form (`-` replaced with `_`).
    pub name: String,
    /// Original `[package].name` from `Cargo.toml`.
    pub raw_name: String,
    /// Optional `[lib].name` normalized (`-` -> `_`) when it differs from `name`.
    pub lib_name: Option<String>,
    /// Repo-relative directory containing `Cargo.toml` (`""` for workspace root).
    pub root_dir: String,
    /// Repo-relative path to `Cargo.toml`.
    pub manifest_path: String,
    /// Normalized names of `[dependencies]` and `[build-dependencies]` (including
    /// `[target.*]` equivalents and renamed `package = ...` aliases).
    pub deps: BTreeSet<String>,
    /// Normalized names of `[dev-dependencies]` (including `[target.*]` equivalents).
    pub dev_deps: BTreeSet<String>,
    /// Declared `[features]` keys.
    pub features: BTreeSet<String>,
}

/// Parsed Cargo workspace crate graph and `[workspace.lints]` metadata.
#[derive(Debug, Clone, Default)]
pub struct WorkspaceLayout {
    /// Normalized crate name -> `CrateInfo`. Also indexed under `[lib].name` when
    /// distinct, via [`Self::crate_by_import_name`].
    pub crates: BTreeMap<String, CrateInfo>,
    /// Alias map from normalized `[lib].name` -> primary normalized package name.
    pub lib_aliases: BTreeMap<String, String>,
    /// Sorted longest `root_dir` first for [`Self::crate_for_path`].
    ordered_roots: Vec<(String, String)>,
    /// Direct reverse dependencies: crate -> set of crates that depend on it
    /// (via `deps | dev_deps`), always including itself.
    pub reverse_deps: BTreeMap<String, BTreeSet<String>>,
    /// Transitive reverse dependencies: crate -> set of crates that directly or
    /// transitively depend on it (via `deps | dev_deps`), always including itself.
    pub transitive_reverse_deps: BTreeMap<String, BTreeSet<String>>,
    /// Canonical JSON rendering of `[workspace.lints]` across workspace manifests.
    pub workspace_lints_text: String,
}

/// Normalize a Cargo crate name into its Rust identifier form (`-` -> `_`).
pub fn normalize_crate_name(name: &str) -> String {
    name.trim().replace('-', "_")
}

impl WorkspaceLayout {
    /// Parse a Cargo workspace layout from `(manifest_path, cargo_toml_text)` pairs.
    pub fn from_manifests<'a>(manifests: impl IntoIterator<Item = (&'a str, &'a str)>) -> Self {
        let mut crates: BTreeMap<String, CrateInfo> = BTreeMap::new();
        let mut lib_aliases: BTreeMap<String, String> = BTreeMap::new();
        let mut workspace_lint_parts: Vec<String> = Vec::new();

        // Collect and sort manifests by path for deterministic output.
        let mut sorted: Vec<(&str, &str)> = manifests.into_iter().collect();
        sorted.sort_by_key(|(p, _)| *p);

        for (manifest_path, text) in sorted {
            let Ok(doc) = text.parse::<toml::Value>() else {
                continue;
            };
            if let Some(ws_lints) = doc
                .get("workspace")
                .and_then(|w| w.get("lints"))
                .and_then(|l| serde_json::to_string(l).ok())
            {
                if workspace_lint_parts.len() < 2 {
                    workspace_lint_parts.push(format!("{manifest_path}: {ws_lints}"));
                }
            }

            let Some(pkg) = doc.get("package").and_then(|p| p.as_table()) else {
                continue;
            };
            let Some(raw_name) = pkg.get("name").and_then(|n| n.as_str()) else {
                continue;
            };
            let name = normalize_crate_name(raw_name);
            if name.is_empty() {
                continue;
            }
            let root_dir = manifest_parent_dir(manifest_path);

            let mut deps = BTreeSet::new();
            let mut dev_deps = BTreeSet::new();
            collect_dep_table(doc.get("dependencies"), &mut deps);
            collect_dep_table(doc.get("build-dependencies"), &mut deps);
            collect_dep_table(doc.get("dev-dependencies"), &mut dev_deps);

            if let Some(targets) = doc.get("target").and_then(|t| t.as_table()) {
                for target_val in targets.values() {
                    collect_dep_table(target_val.get("dependencies"), &mut deps);
                    collect_dep_table(target_val.get("build-dependencies"), &mut deps);
                    collect_dep_table(target_val.get("dev-dependencies"), &mut dev_deps);
                }
            }

            let lib_name = doc
                .get("lib")
                .and_then(|l| l.get("name"))
                .and_then(|n| n.as_str())
                .map(normalize_crate_name)
                .filter(|n| !n.is_empty() && n != &name);
            if let Some(ref alias) = lib_name {
                lib_aliases.insert(alias.clone(), name.clone());
                deps.insert(alias.clone());
            }

            let mut features = BTreeSet::new();
            if let Some(ft) = doc.get("features").and_then(|f| f.as_table()) {
                for key in ft.keys() {
                    features.insert(key.clone());
                }
            }

            crates.insert(
                name.clone(),
                CrateInfo {
                    name,
                    raw_name: raw_name.to_string(),
                    lib_name,
                    root_dir,
                    manifest_path: manifest_path.to_string(),
                    deps,
                    dev_deps,
                    features,
                },
            );
        }

        // Build ordered roots (longest root_dir first; empty root_dir matches last).
        let mut ordered_roots: Vec<(String, String)> = crates
            .values()
            .map(|c| (c.root_dir.clone(), c.name.clone()))
            .collect();
        ordered_roots.sort_by(|a, b| b.0.len().cmp(&a.0.len()).then_with(|| a.0.cmp(&b.0)));

        // Direct reverse_deps: every crate includes itself, plus any crate listing it
        // (or its [lib].name alias) in deps or dev_deps.
        let mut reverse_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for cname in crates.keys() {
            let mut set = BTreeSet::new();
            set.insert(cname.clone());
            reverse_deps.insert(cname.clone(), set);
        }
        for (cname, cinfo) in &crates {
            for dep in cinfo.deps.iter().chain(cinfo.dev_deps.iter()) {
                let target = if crates.contains_key(dep) {
                    Some(dep.as_str())
                } else {
                    lib_aliases.get(dep).map(String::as_str)
                };
                if let Some(target_crate) = target {
                    if let Some(set) = reverse_deps.get_mut(target_crate) {
                        set.insert(cname.clone());
                    }
                }
            }
        }

        // Transitive reverse_deps via BFS over direct reverse_deps.
        let mut transitive_reverse_deps: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
        for start in crates.keys() {
            let mut visited = BTreeSet::new();
            let mut queue = VecDeque::new();
            visited.insert(start.clone());
            queue.push_back(start.clone());
            while let Some(curr) = queue.pop_front() {
                if let Some(nexts) = reverse_deps.get(&curr) {
                    for next in nexts {
                        if visited.insert(next.clone()) {
                            queue.push_back(next.clone());
                        }
                    }
                }
            }
            transitive_reverse_deps.insert(start.clone(), visited);
        }

        Self {
            crates,
            lib_aliases,
            ordered_roots,
            reverse_deps,
            transitive_reverse_deps,
            workspace_lints_text: workspace_lint_parts.join(" | "),
        }
    }

    /// Resolve the owning crate for a repo-relative file path (longest `root_dir` first).
    pub fn crate_for_path(&self, path: &str) -> Option<&CrateInfo> {
        for (root_dir, cname) in &self.ordered_roots {
            if root_dir.is_empty()
                || path == root_dir
                || path
                    .strip_prefix(root_dir.as_str())
                    .is_some_and(|rest| rest.starts_with('/'))
            {
                return self.crates.get(cname);
            }
        }
        None
    }

    /// Look up a workspace crate by its import name (package name or `[lib].name`).
    pub fn crate_by_import_name(&self, import_name: &str) -> Option<&CrateInfo> {
        let norm = normalize_crate_name(import_name);
        if let Some(info) = self.crates.get(&norm) {
            return Some(info);
        }
        self.lib_aliases
            .get(&norm)
            .and_then(|canonical| self.crates.get(canonical))
    }

    /// Whether `import_name` matches any workspace crate (by package name or `[lib].name`).
    pub fn is_workspace_crate(&self, import_name: &str) -> bool {
        self.crate_by_import_name(import_name).is_some()
    }

    /// Source root directory for a crate (`"{root_dir}/src"` or `"src"`).
    pub fn crate_src_dir(cinfo: &CrateInfo) -> String {
        if cinfo.root_dir.is_empty() {
            "src".to_string()
        } else {
            format!("{}/src", cinfo.root_dir)
        }
    }

    /// Canonical short hash of `workspace_lints_text` for KV-prefix cache keying.
    pub fn workspace_lints_hash_short(&self) -> String {
        // Stable FNV-1a 64-bit hex (zero extra dependencies, deterministic across platforms).
        let mut hash: u64 = 0xcbf29ce484222325;
        for b in self.workspace_lints_text.as_bytes() {
            hash ^= u64::from(*b);
            hash = hash.wrapping_mul(0x100000001b3);
        }
        format!("{hash:016x}")
    }
}

fn manifest_parent_dir(manifest_path: &str) -> String {
    match manifest_path.rsplit_once('/') {
        Some((dir, _)) => dir.to_string(),
        None => String::new(),
    }
}

fn collect_dep_table(table_val: Option<&toml::Value>, out: &mut BTreeSet<String>) {
    let Some(table) = table_val.and_then(|v| v.as_table()) else {
        return;
    };
    for (dep_key, dep_val) in table {
        let norm_key = normalize_crate_name(dep_key);
        if !norm_key.is_empty() {
            out.insert(norm_key);
        }
        if let Some(pkg) = dep_val.get("package").and_then(|p| p.as_str()) {
            let norm_pkg = normalize_crate_name(pkg);
            if !norm_pkg.is_empty() {
                out.insert(norm_pkg);
            }
        }
    }
}
