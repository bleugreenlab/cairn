//! Zero-checkout git ODB + commit-keyed `CodeMap.imports` snapshot loader for
//! Arm-0 preparation.
//!
//! Reads diffs, `Cargo.toml` manifests, crate `base_tree_oid`s, and candidate
//! `.rs` blobs directly through `cairn_codec::ObjectStore` inside
//! `tokio::task::spawn_blocking` — no worktree checkout, zero `rustc`.

use std::collections::{BTreeMap, BTreeSet};
use std::path::PathBuf;
use std::time::Duration;

use cairn_codec::diff::render_range_file_diffs;
use cairn_codec::objects::{ObjectReadLimits, ObjectStore, TreeEntryKind};
use cairn_db::storage::LocalDb;
use cairn_symbols::symbols::rust_arm0::{
    compute_api_deltas, is_test_only_path, parse_rust_file, prepare_patch, Arm0Config, Arm0Input,
    Arm0Output, EditedFileInput, WorkspaceLayout,
};

const MAX_SCAN_BLOB_BYTES: usize = 350_000;
const MAX_CANDIDATE_FILES: usize = 120;
const MAX_CHANGED_SYMBOLS: usize = 64;
const MAX_BASE_PREFIX_FILES_PER_CRATE: usize = 24;
const OBJECT_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Result of preparing a commit pair via the git object store.
#[derive(Debug, Clone)]
pub struct SnapshotPrepResult {
    pub arm0: Arm0Output,
    pub has_rust_changes: bool,
}

/// Load base/head snapshots for `(base_commit_sha, head_sha)` directly from
/// `repo_path`'s git ODB (combined with commit-keyed `CodeMap.imports` when
/// cached) and execute the pure Rust Arm-0 preparer.
pub async fn prepare_check_in_snapshot(
    db: &LocalDb,
    repo_path: PathBuf,
    project_id: &str,
    base_commit_sha: &str,
    head_sha: &str,
    config: Arm0Config,
) -> Result<SnapshotPrepResult, String> {
    let codemap_imports =
        match crate::projects::codemap::imports_at_commit(db, project_id, base_commit_sha).await {
            Ok(imports) => imports,
            Err(err) => {
                log::warn!(
                    "check_in_risk: codemap::imports_at_commit failed for project={} base={}: {}",
                    project_id,
                    base_commit_sha,
                    err
                );
                None
            }
        };

    let base_sha = base_commit_sha.to_string();
    let head_sha = head_sha.to_string();
    tokio::task::spawn_blocking(move || {
        prepare_snapshot_blocking(&repo_path, &base_sha, &head_sha, codemap_imports, config)
    })
    .await
    .map_err(|err| format!("check_in_risk snapshot task panicked: {err}"))?
}

fn prepare_snapshot_blocking(
    repo_path: &std::path::Path,
    base_sha: &str,
    head_sha: &str,
    codemap_imports: Option<Vec<(String, String)>>,
    config: Arm0Config,
) -> Result<SnapshotPrepResult, String> {
    let store = ObjectStore::new(repo_path, None)?;
    let diff_files = render_range_file_diffs(&store, base_sha, head_sha)?;

    let mut edited_rs_diffs: Vec<(String, String)> = Vec::new();
    let mut edited_manifest_paths: Vec<String> = Vec::new();
    for df in diff_files {
        if df.binary {
            continue;
        }
        if df.path.ends_with(".rs") {
            edited_rs_diffs.push((df.path, df.patch));
        } else if is_cargo_toml(&df.path) {
            edited_manifest_paths.push(df.path);
        }
    }

    if edited_rs_diffs.is_empty() && edited_manifest_paths.is_empty() {
        let empty_input = Arm0Input {
            base_commit_sha: base_sha.to_string(),
            head_sha: head_sha.to_string(),
            config,
            ..Arm0Input::default()
        };
        return Ok(SnapshotPrepResult {
            arm0: prepare_patch(&empty_input),
            has_rust_changes: false,
        });
    }

    let walk_limits = ObjectReadLimits::new(None, None, None, OBJECT_READ_TIMEOUT);
    let blob_limits =
        ObjectReadLimits::new(None, None, Some(MAX_SCAN_BLOB_BYTES), OBJECT_READ_TIMEOUT);

    // Index base and head trees for Cargo.toml manifests and .rs blob OIDs.
    let base_items = store
        .walk_commit(base_sha, "", &walk_limits)
        .map_err(|e| format!("walking base commit {base_sha}: {e}"))?;
    let head_items = store
        .walk_commit(head_sha, "", &walk_limits)
        .map_err(|e| format!("walking head commit {head_sha}: {e}"))?;

    let mut base_rs_oids: BTreeMap<String, String> = BTreeMap::new();
    let mut head_rs_oids: BTreeMap<String, String> = BTreeMap::new();
    let mut base_cargo_manifests: BTreeMap<String, String> = BTreeMap::new();
    let mut head_cargo_manifests: BTreeMap<String, String> = BTreeMap::new();

    for item in base_items {
        if item.kind != TreeEntryKind::Blob {
            continue;
        }
        if item.path.ends_with(".rs") {
            base_rs_oids.insert(item.path, item.oid);
        } else if is_cargo_toml(&item.path) {
            if let Some(txt) = read_utf8_blob(&store, &item.oid, &blob_limits) {
                base_cargo_manifests.insert(item.path, txt);
            }
        }
    }
    for item in head_items {
        if item.kind != TreeEntryKind::Blob {
            continue;
        }
        if item.path.ends_with(".rs") {
            head_rs_oids.insert(item.path, item.oid);
        } else if is_cargo_toml(&item.path) {
            if let Some(txt) = read_utf8_blob(&store, &item.oid, &blob_limits) {
                head_cargo_manifests.insert(item.path, txt);
            }
        }
    }

    let base_layout = WorkspaceLayout::from_manifests(
        base_cargo_manifests
            .iter()
            .map(|(p, t)| (p.as_str(), t.as_str())),
    );
    let head_layout = WorkspaceLayout::from_manifests(
        head_cargo_manifests
            .iter()
            .map(|(p, t)| (p.as_str(), t.as_str())),
    );

    struct PrelimParsed {
        path: String,
        base: Option<cairn_symbols::symbols::rust_arm0::ParsedRustFile>,
        head: Option<cairn_symbols::symbols::rust_arm0::ParsedRustFile>,
        crate_name: Option<String>,
    }

    // Read base/head blobs for edited .rs files and compute preliminary API deltas.
    let mut edited_files: Vec<EditedFileInput> = Vec::with_capacity(edited_rs_diffs.len());
    let mut edited_set: BTreeSet<String> = BTreeSet::new();
    let mut edited_crates: BTreeSet<String> = BTreeSet::new();
    let mut head_module_sources: BTreeMap<String, String> = BTreeMap::new();
    let mut prelim_parsed: Vec<PrelimParsed> = Vec::with_capacity(edited_rs_diffs.len());

    for (path, patch) in edited_rs_diffs {
        edited_set.insert(path.clone());
        let base_source = base_rs_oids
            .get(&path)
            .and_then(|oid| read_utf8_blob(&store, oid, &blob_limits));
        let head_source = head_rs_oids
            .get(&path)
            .and_then(|oid| read_utf8_blob(&store, oid, &blob_limits));
        let cname = head_layout
            .crate_for_path(&path)
            .or_else(|| base_layout.crate_for_path(&path))
            .map(|c| c.name.clone());
        if let Some(ref c) = cname {
            edited_crates.insert(c.clone());
        }
        if let Some(ref hs) = head_source {
            head_module_sources.insert(path.clone(), hs.clone());
        }
        let b_pf = base_source.as_deref().map(parse_rust_file);
        let h_pf = head_source.as_deref().map(parse_rust_file);
        prelim_parsed.push(PrelimParsed {
            path: path.clone(),
            base: b_pf,
            head: h_pf,
            crate_name: cname,
        });
        edited_files.push(EditedFileInput {
            path,
            base_source,
            head_source,
            unified_diff: patch,
        });
    }

    let prelim_deltas = compute_api_deltas(prelim_parsed.iter().map(|entry| {
        (
            entry.path.as_str(),
            entry.base.as_ref(),
            entry.head.as_ref(),
            entry.crate_name.as_deref(),
        )
    }));
    let changed_symbols: Vec<String> = prelim_deltas
        .changed_symbols()
        .into_iter()
        .take(MAX_CHANGED_SYMBOLS)
        .collect();
    let affected_crates = prelim_deltas.affected_crates(&head_layout);

    // Hybrid reverse-importer candidate discovery:
    // 1) Commit-keyed CodeMap.imports (exact reverse edges on base)
    let mut candidate_paths: BTreeSet<String> = BTreeSet::new();
    let mut relevant_edges: Vec<(String, String)> = Vec::new();
    if let Some(edges) = codemap_imports {
        for (from, to) in edges {
            if !from.ends_with(".rs") || edited_set.contains(&from) {
                continue;
            }
            let targets_edited = edited_set.contains(&to)
                || head_layout
                    .crate_for_path(&to)
                    .is_some_and(|c| edited_crates.contains(&c.name));
            if targets_edited {
                relevant_edges.push((from.clone(), to));
                if head_rs_oids.contains_key(&from) && candidate_paths.len() < MAX_CANDIDATE_FILES {
                    candidate_paths.insert(from);
                }
            }
        }
    }

    // Load CodeMap candidates into head_module_sources.
    for p in &candidate_paths {
        if !head_module_sources.contains_key(p) {
            if let Some(oid) = head_rs_oids.get(p) {
                if let Some(src) = read_utf8_blob(&store, oid, &blob_limits) {
                    head_module_sources.insert(p.clone(), src);
                }
            }
        }
    }

    // 2) Union with untouched .rs files in transitive reverse_deps containing any changed symbol.
    if !changed_symbols.is_empty() && !affected_crates.is_empty() {
        for (path, oid) in &head_rs_oids {
            if candidate_paths.len() >= MAX_CANDIDATE_FILES {
                break;
            }
            if edited_set.contains(path) || candidate_paths.contains(path) {
                continue;
            }
            let Some(ci) = head_layout.crate_for_path(path) else {
                continue;
            };
            if !affected_crates.contains(&ci.name) {
                continue;
            }
            let Some(src) = read_utf8_blob(&store, oid, &blob_limits) else {
                continue;
            };
            if changed_symbols.iter().any(|sym| src.contains(sym.as_str())) {
                candidate_paths.insert(path.clone());
                head_module_sources.insert(path.clone(), src);
            }
        }
    }

    // 3) Load head module sources referenced by edited files' `use` imports (for
    //    `unresolved_import_leaf` visibility checks and cross-crate E0063 resolution).
    let mut crates_to_load_modules: BTreeSet<String> = edited_crates.clone();
    for entry in &prelim_parsed {
        if let Some(ref h_pf) = entry.head {
            for u in &h_pf.uses {
                if let Some(root_seg) = u.full_path.split("::").next() {
                    if let Some(ci) = head_layout.crate_by_import_name(root_seg) {
                        crates_to_load_modules.insert(ci.name.clone());
                        // One hop of dependencies for `pub use` re-exports (e.g. crate_c -> crate_b -> crate_a).
                        for dep in &ci.deps {
                            if let Some(dep_ci) = head_layout.crate_by_import_name(dep) {
                                crates_to_load_modules.insert(dep_ci.name.clone());
                            }
                        }
                    }
                }
            }
        }
    }
    let mut loaded_extra_modules = 0usize;
    const MAX_EXTRA_MODULES: usize = 400;
    for (path, oid) in &head_rs_oids {
        if loaded_extra_modules >= MAX_EXTRA_MODULES {
            break;
        }
        if head_module_sources.contains_key(path) {
            continue;
        }
        if let Some(ci) = head_layout.crate_for_path(path) {
            if crates_to_load_modules.contains(&ci.name) {
                if let Some(src) = read_utf8_blob(&store, oid, &blob_limits) {
                    head_module_sources.insert(path.clone(), src);
                    loaded_extra_modules += 1;
                }
            }
        }
    }

    // 4) Resolve crate base_tree_oids and up to 24 base src/ files per active crate for KV prefixes.
    let mut prefix_crates: BTreeSet<String> = edited_crates;
    for p in &candidate_paths {
        if let Some(ci) = head_layout
            .crate_for_path(p)
            .or_else(|| base_layout.crate_for_path(p))
        {
            prefix_crates.insert(ci.name.clone());
        }
    }

    let base_root_tree = store
        .commit_root_tree(base_sha, &walk_limits)
        .map_err(|e| format!("reading root tree of base {base_sha}: {e}"))?;
    let mut crate_base_tree_oids: BTreeMap<String, String> = BTreeMap::new();
    let mut crate_base_api_sources: BTreeMap<String, BTreeMap<String, String>> = BTreeMap::new();

    for cname in &prefix_crates {
        let Some(cinfo) = base_layout.crates.get(cname) else {
            continue;
        };
        let tree_oid = resolve_dir_tree_oid(&store, &base_root_tree, &cinfo.root_dir, &walk_limits)
            .unwrap_or_else(|| base_root_tree.clone());
        crate_base_tree_oids.insert(cname.clone(), tree_oid);

        let src_prefix = format!("{}/", WorkspaceLayout::crate_src_dir(cinfo));
        let mut src_candidates: Vec<(&String, &String)> = base_rs_oids
            .iter()
            .filter(|(p, _)| p.starts_with(&src_prefix) && !is_test_only_path(p))
            .collect();
        src_candidates.sort_by(|(a, _), (b, _)| {
            let a_root = !(a.ends_with("/lib.rs") || a.ends_with("/mod.rs"));
            let b_root = !(b.ends_with("/lib.rs") || b.ends_with("/mod.rs"));
            let a_depth = a.bytes().filter(|&c| c == b'/').count();
            let b_depth = b.bytes().filter(|&c| c == b'/').count();
            a_root
                .cmp(&b_root)
                .then_with(|| a_depth.cmp(&b_depth))
                .then_with(|| a.cmp(b))
        });

        let mut api_map = BTreeMap::new();
        for (p, oid) in src_candidates
            .into_iter()
            .take(MAX_BASE_PREFIX_FILES_PER_CRATE)
        {
            if let Some(src) = read_utf8_blob(&store, oid, &blob_limits) {
                api_map.insert(p.clone(), src);
            }
        }
        crate_base_api_sources.insert(cname.clone(), api_map);
    }

    let arm0_input = Arm0Input {
        base_commit_sha: base_sha.to_string(),
        head_sha: head_sha.to_string(),
        base_cargo_manifests,
        head_cargo_manifests,
        crate_base_tree_oids,
        crate_base_api_sources,
        edited_files,
        edited_manifest_paths,
        head_module_sources,
        untouched_candidate_paths: candidate_paths.into_iter().collect(),
        reverse_importer_edges: relevant_edges,
        config,
    };

    Ok(SnapshotPrepResult {
        arm0: prepare_patch(&arm0_input),
        has_rust_changes: true,
    })
}

fn is_cargo_toml(path: &str) -> bool {
    path == "Cargo.toml" || path.ends_with("/Cargo.toml")
}

fn read_utf8_blob(store: &ObjectStore, oid: &str, limits: &ObjectReadLimits) -> Option<String> {
    let bytes = store.blob(oid, limits).ok()?;
    String::from_utf8(bytes).ok()
}

fn resolve_dir_tree_oid(
    store: &ObjectStore,
    root_tree_oid: &str,
    dir_path: &str,
    limits: &ObjectReadLimits,
) -> Option<String> {
    if dir_path.is_empty() {
        return Some(root_tree_oid.to_string());
    }
    let mut cur = root_tree_oid.to_string();
    for seg in dir_path.split('/').filter(|s| !s.is_empty()) {
        let entries = store.tree_entries(&cur, limits).ok()?;
        let next = entries
            .into_iter()
            .find(|e| e.kind == TreeEntryKind::Tree && e.name == seg)?;
        cur = next.oid;
    }
    Some(cur)
}
