//! Native, repo-agnostic Rust Arm-0 symbolic preparer and compact Rep S builder.
//!
//! Pure leaf module with zero git, database, filesystem, or model I/O: callers
//! inject base/head file snapshots, `Cargo.toml` manifests, and unified diffs
//! directly from an object store or in-memory fixture.

pub mod analysis;
pub mod cargo_graph;
pub mod deltas;
pub mod parser;
pub mod rep_s;
pub mod scrub;

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};

pub use analysis::{parse_diff_hunks, Arm0Finding, DiffHunks, FindingCategory};
pub use cargo_graph::{normalize_crate_name, CrateInfo, WorkspaceLayout};
pub use deltas::{
    compute_api_deltas, modified_api_symbols_from_deltas, ApiDeltas, CheckInSymbolDelta, EnumDelta,
    FnArityDelta, ModifiedApiSymbol, RemovedSymbol, StructDelta,
};
pub use parser::{is_test_only_path, parse_rust_file, ParsedRustFile, Visibility};
pub use rep_s::{
    build_crate_prefix, est_tokens, RepSRole, RepSUnit, DEFAULT_MAX_ENCLOSING_BYTES,
    DEFAULT_MAX_PREFIX_BYTES, DEFAULT_MAX_UNIT_TOKENS, DEFAULT_MAX_UNTOUCHED_PER_PATCH,
};
pub use scrub::scrub;

/// Canonical version identifier for this native Rust Arm-0 preparer.
pub const PREPARER_VERSION: &str = "rust-arm0-v1";

/// Tunable Arm-0 preparation budgets (all defaults repo-agnostic).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Arm0Config {
    pub max_untouched_per_patch: usize,
    pub max_unit_tokens: usize,
    pub max_prefix_bytes: usize,
    pub max_enclosing_bytes: usize,
}

impl Default for Arm0Config {
    fn default() -> Self {
        Self {
            max_untouched_per_patch: DEFAULT_MAX_UNTOUCHED_PER_PATCH,
            max_unit_tokens: DEFAULT_MAX_UNIT_TOKENS,
            max_prefix_bytes: DEFAULT_MAX_PREFIX_BYTES,
            max_enclosing_bytes: DEFAULT_MAX_ENCLOSING_BYTES,
        }
    }
}

/// One edited `.rs` file in the patch under evaluation.
#[derive(Debug, Clone)]
pub struct EditedFileInput {
    pub path: String,
    pub base_source: Option<String>,
    pub head_source: Option<String>,
    pub unified_diff: String,
}

/// Complete injected input for [`prepare_patch`].
#[derive(Debug, Clone, Default)]
pub struct Arm0Input {
    pub base_commit_sha: String,
    pub head_sha: String,
    pub base_cargo_manifests: BTreeMap<String, String>,
    pub head_cargo_manifests: BTreeMap<String, String>,
    /// Normalized crate name -> base tree OID hex (for byte-stable KV-prefix keys).
    pub crate_base_tree_oids: BTreeMap<String, String>,
    /// Normalized crate name -> `(file_path -> base_source)` for non-test `src/` files
    /// used to render the base crate public API outline prefix.
    pub crate_base_api_sources: BTreeMap<String, BTreeMap<String, String>>,
    /// Edited `.rs` files in `(base_commit_sha, head_sha)`.
    pub edited_files: Vec<EditedFileInput>,
    /// Changed `Cargo.toml` manifest paths in `(base_commit_sha, head_sha)`.
    /// Recorded in `CheckInSymbolDelta` without emitting Rust Rep S scoring units.
    pub edited_manifest_paths: Vec<String>,
    /// Head `.rs` sources needed for module resolution, cross-crate struct lookup,
    /// and untouched reverse-importer omission scanning.
    pub head_module_sources: BTreeMap<String, String>,
    /// Untouched reverse-importer candidate `.rs` paths (their source is read from
    /// `head_module_sources`).
    pub untouched_candidate_paths: Vec<String>,
    /// Optional `(from, to)` import edges (e.g. from commit-keyed `CodeMap.imports`
    /// or `dependency::import_edges_from_sources`) for exact reverse-importer
    /// provenance in `CheckInSymbolDelta`.
    pub reverse_importer_edges: Vec<(String, String)>,
    pub config: Arm0Config,
}

/// Complete output of [`prepare_patch`].
#[derive(Debug, Clone)]
pub struct Arm0Output {
    pub preparer_version: String,
    pub findings: Vec<Arm0Finding>,
    pub symbol_delta: CheckInSymbolDelta,
    pub prefixes: BTreeMap<String, String>,
    pub units: Vec<RepSUnit>,
    pub edited_rust_files: usize,
    pub edited_rust_lines: usize,
    pub untouched_flagged_files: usize,
}

/// Run the full deterministic Arm-0 pipeline and build Rep S prompt units.
pub fn prepare_patch(input: &Arm0Input) -> Arm0Output {
    let base_layout = WorkspaceLayout::from_manifests(
        input
            .base_cargo_manifests
            .iter()
            .map(|(p, t)| (p.as_str(), t.as_str())),
    );
    let head_layout = WorkspaceLayout::from_manifests(
        input
            .head_cargo_manifests
            .iter()
            .map(|(p, t)| (p.as_str(), t.as_str())),
    );

    // Ensure all edited head sources are also visible in the module resolution map.
    let mut head_modules = input.head_module_sources.clone();
    for ef in &input.edited_files {
        if let Some(ref hs) = ef.head_source {
            head_modules
                .entry(ef.path.clone())
                .or_insert_with(|| hs.clone());
        }
    }

    let mut edited_files_sorted: Vec<&EditedFileInput> = input.edited_files.iter().collect();
    edited_files_sorted.sort_by(|a, b| a.path.cmp(&b.path));

    let mut edited_parsed: rep_s::EditedParsedMap = BTreeMap::new();
    let mut hunks_by_path: BTreeMap<String, DiffHunks> = BTreeMap::new();
    let mut edited_set: BTreeSet<String> = BTreeSet::new();
    let mut edited_crates: BTreeSet<String> = BTreeSet::new();
    let mut file_crate_map: BTreeMap<String, String> = BTreeMap::new();
    let mut edited_rust_lines = 0usize;

    for ef in &edited_files_sorted {
        edited_set.insert(ef.path.clone());
        let b_pf = ef.base_source.as_deref().map(parse_rust_file);
        let h_pf = ef.head_source.as_deref().map(parse_rust_file);
        let cinfo = head_layout
            .crate_for_path(&ef.path)
            .or_else(|| base_layout.crate_for_path(&ef.path))
            .cloned();
        if let Some(ref ci) = cinfo {
            edited_crates.insert(ci.name.clone());
            file_crate_map.insert(ef.path.clone(), ci.name.clone());
        }
        let hunks = parse_diff_hunks(&ef.unified_diff);
        edited_rust_lines += hunks.new_changed.len() + hunks.old_changed.len();
        hunks_by_path.insert(ef.path.clone(), hunks);
        edited_parsed.insert(
            ef.path.clone(),
            rep_s::EditedParsedEntry {
                base: b_pf,
                head: h_pf,
                crate_info: cinfo,
            },
        );
    }

    // 1. Compute base-vs-head API deltas.
    let deltas = compute_api_deltas(edited_parsed.iter().map(|(path, entry)| {
        (
            path.as_str(),
            entry.base.as_ref(),
            entry.head.as_ref(),
            entry.crate_info.as_ref().map(|c| c.name.as_str()),
        )
    }));

    let mut parsed_cache: BTreeMap<String, ParsedRustFile> = BTreeMap::new();
    let mut all_findings: Vec<Arm0Finding> = Vec::new();
    let mut findings_by_path: BTreeMap<String, Vec<Arm0Finding>> = BTreeMap::new();

    // 2. Scan edited files (both API omissions and edited-file import/lint ledger).
    for ef in &edited_files_sorted {
        let Some(ref head_src) = ef.head_source else {
            continue;
        };
        let Some(entry) = edited_parsed.get(&ef.path) else {
            continue;
        };
        let Some(ref h_pf) = entry.head else {
            continue;
        };
        let b_pf = &entry.base;
        let cinfo = &entry.crate_info;
        let hunks = hunks_by_path.get(&ef.path).cloned().unwrap_or_default();

        let mut file_findings = analysis::scan_file_for_omissions(
            &ef.path,
            head_src,
            h_pf,
            cinfo.as_ref(),
            &head_layout,
            &deltas,
            false,
            Some(&hunks.new_changed),
            &head_modules,
            &mut parsed_cache,
        );
        let ledger = analysis::scan_edited_file_ledger(
            &ef.path,
            head_src,
            b_pf.as_ref(),
            h_pf,
            &hunks,
            cinfo.as_ref(),
            &head_layout,
            &head_modules,
            &mut parsed_cache,
        );
        file_findings.extend(ledger);
        if !file_findings.is_empty() {
            all_findings.extend(file_findings.iter().cloned());
            findings_by_path.insert(ef.path.clone(), file_findings);
        }
    }

    // 3. Scan untouched reverse-importer candidates for omissions.
    let mut untouched_candidates: BTreeSet<String> = BTreeSet::new();
    for p in &input.untouched_candidate_paths {
        if !edited_set.contains(p) {
            untouched_candidates.insert(p.clone());
        }
    }

    let mut untouched_hits: Vec<(String, Vec<Arm0Finding>, f64)> = Vec::new();
    for up in &untouched_candidates {
        let Some(usrc) = head_modules.get(up) else {
            continue;
        };
        let cinfo = head_layout
            .crate_for_path(up)
            .or_else(|| base_layout.crate_for_path(up));
        if let Some(ci) = cinfo {
            file_crate_map.insert(up.clone(), ci.name.clone());
        }
        let upf = parsed_cache
            .entry(up.clone())
            .or_insert_with(|| parse_rust_file(usrc))
            .clone();
        let ufs = analysis::scan_file_for_omissions(
            up,
            usrc,
            &upf,
            cinfo,
            &head_layout,
            &deltas,
            true,
            None,
            &head_modules,
            &mut parsed_cache,
        );
        if !ufs.is_empty() {
            let sev_sum: f64 = ufs.iter().map(|f| f.severity).sum();
            untouched_hits.push((up.clone(), ufs, sev_sum));
        }
    }

    // Rank untouched hits by (-sum_severity, -count, path) and cap at max_untouched_per_patch (default 12).
    untouched_hits.sort_by(|a, b| {
        b.2.total_cmp(&a.2)
            .then_with(|| b.1.len().cmp(&a.1.len()))
            .then_with(|| a.0.cmp(&b.0))
    });
    untouched_hits.truncate(input.config.max_untouched_per_patch);

    for (up, ufs, _) in &untouched_hits {
        all_findings.extend(ufs.iter().cloned());
        findings_by_path.insert(up.clone(), ufs.clone());
    }

    // 4. Assemble CheckInSymbolDelta with source-qualified reverse-importer provenance
    //    and changed Cargo.toml manifest ownership (without creating Rust scoring units).
    let mut delta_edited_files: BTreeSet<String> = edited_set.clone();
    for mp in &input.edited_manifest_paths {
        delta_edited_files.insert(mp.clone());
        if let Some(ci) = head_layout
            .crate_for_path(mp)
            .or_else(|| base_layout.crate_for_path(mp))
        {
            edited_crates.insert(ci.name.clone());
            file_crate_map.insert(mp.clone(), ci.name.clone());
        }
    }

    let mut reverse_importer_files: BTreeSet<String> = BTreeSet::new();
    let mut reverse_importer_crates: BTreeSet<String> = BTreeSet::new();
    let mut rev_by_source_file: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut rev_by_crate: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();

    for (from, to) in &input.reverse_importer_edges {
        if edited_set.contains(from) {
            continue;
        }
        let target_is_edited_file = edited_set.contains(to);
        let target_crate = head_layout
            .crate_for_path(to)
            .or_else(|| base_layout.crate_for_path(to))
            .map(|c| c.name.as_str());
        let target_in_edited_crate = target_crate.is_some_and(|c| edited_crates.contains(c));
        if target_is_edited_file || target_in_edited_crate {
            reverse_importer_files.insert(from.clone());
            if target_is_edited_file {
                rev_by_source_file
                    .entry(to.clone())
                    .or_default()
                    .insert(from.clone());
            }
            if let Some(tc) = target_crate {
                if edited_crates.contains(tc) {
                    rev_by_crate
                        .entry(tc.to_string())
                        .or_default()
                        .insert(from.clone());
                }
            }
            if let Some(ci) = head_layout
                .crate_for_path(from)
                .or_else(|| base_layout.crate_for_path(from))
            {
                reverse_importer_crates.insert(ci.name.clone());
                file_crate_map.insert(from.clone(), ci.name.clone());
            }
        }
    }

    // Attribute untouched Arm-0 findings using ONLY positively resolved AST/import
    // provenance carried directly on each finding (never heuristic name/arity matches
    // or diagnostic substring checks). Unverified heuristic hits remain in `findings`
    // and scoring units, but stay out of `reverse_importer_files` and qualified maps.
    for (up, ufs, _) in &untouched_hits {
        let mut has_verified_provenance = false;
        for f in ufs {
            if let Some(ref src_path) = f.origin_source_path {
                rev_by_source_file
                    .entry(src_path.clone())
                    .or_default()
                    .insert(up.clone());
                has_verified_provenance = true;
            }
            if let Some(ref src_crate) = f.origin_crate_name {
                rev_by_crate
                    .entry(src_crate.clone())
                    .or_default()
                    .insert(up.clone());
                has_verified_provenance = true;
            }
        }
        if has_verified_provenance {
            reverse_importer_files.insert(up.clone());
            if let Some(ci) = head_layout
                .crate_for_path(up)
                .or_else(|| base_layout.crate_for_path(up))
            {
                reverse_importer_crates.insert(ci.name.clone());
                file_crate_map.insert(up.clone(), ci.name.clone());
            }
        }
    }

    for ec in &edited_crates {
        if let Some(rev) = head_layout.transitive_reverse_deps.get(ec) {
            for rc in rev {
                if rc != ec {
                    reverse_importer_crates.insert(rc.clone());
                }
            }
        }
    }

    let reverse_importers_by_source_file: BTreeMap<String, Vec<String>> = rev_by_source_file
        .into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect();
    let reverse_importers_by_crate: BTreeMap<String, Vec<String>> = rev_by_crate
        .into_iter()
        .map(|(k, v)| (k, v.into_iter().collect()))
        .collect();

    let symbol_delta = CheckInSymbolDelta {
        base_commit_sha: input.base_commit_sha.clone(),
        head_sha: input.head_sha.clone(),
        edited_files: delta_edited_files.into_iter().collect(),
        edited_crates: edited_crates.into_iter().collect(),
        modified_api_symbols: modified_api_symbols_from_deltas(&deltas),
        reverse_importer_files: reverse_importer_files.into_iter().collect(),
        reverse_importer_crates: reverse_importer_crates.into_iter().collect(),
        file_crate_map,
        reverse_importers_by_source_file,
        reverse_importers_by_crate,
    };

    // 5. Build byte-stable crate prefixes and Rep S units.
    let mut prefixes: BTreeMap<String, String> = BTreeMap::new();
    let mut prefix_cache: BTreeMap<String, (String, String)> = BTreeMap::new();
    let mut get_prefix = |cname: &str| -> (String, String) {
        if let Some(hit) = prefix_cache.get(cname) {
            return hit.clone();
        }
        let oid = input
            .crate_base_tree_oids
            .get(cname)
            .map(String::as_str)
            .unwrap_or("0000000000000000");
        let built = build_crate_prefix(
            cname,
            oid,
            &base_layout,
            input.crate_base_api_sources.get(cname),
            input.config.max_prefix_bytes,
        );
        prefixes.insert(built.0.clone(), built.1.clone());
        prefix_cache.insert(cname.to_string(), built.clone());
        built
    };

    let untouched_summary: String = untouched_hits
        .iter()
        .take(12)
        .flat_map(|(up, ufs, _)| {
            ufs.iter()
                .take(3)
                .map(move |f| format!("- {up}:L{} [{}] {}", f.line, f.code, f.detail))
        })
        .collect::<Vec<_>>()
        .join("\n");

    let mut units: Vec<RepSUnit> = Vec::new();
    for ef in &edited_files_sorted {
        let Some(entry) = edited_parsed.get(&ef.path) else {
            continue;
        };
        let h_pf = &entry.head;
        let cinfo = &entry.crate_info;
        let cname = cinfo.as_ref().map(|c| c.name.as_str()).unwrap_or("unknown");
        let (pkey, prefix) = get_prefix(cname);
        let hunks = hunks_by_path.get(&ef.path).cloned().unwrap_or_default();
        let file_findings: Vec<&Arm0Finding> = findings_by_path
            .get(&ef.path)
            .map(|v| v.iter().collect())
            .unwrap_or_default();

        let edited_units = rep_s::build_edited_rep_s_units(
            &ef.path,
            cname,
            &pkey,
            &prefix,
            ef.head_source.as_deref().unwrap_or(""),
            h_pf.as_ref(),
            &ef.unified_diff,
            &hunks,
            &edited_parsed,
            &deltas,
            &file_findings,
            &untouched_summary,
            input.config.max_unit_tokens,
            input.config.max_enclosing_bytes,
        );
        units.extend(edited_units);
    }

    for (up, ufs, _) in &untouched_hits {
        let cname = head_layout
            .crate_for_path(up)
            .or_else(|| base_layout.crate_for_path(up))
            .map(|c| c.name.as_str())
            .unwrap_or("unknown");
        let (pkey, prefix) = get_prefix(cname);
        let usrc = head_modules.get(up).map(String::as_str).unwrap_or("");
        let upf = parsed_cache.get(up);
        let frefs: Vec<&Arm0Finding> = ufs.iter().collect();
        let unit = rep_s::build_untouched_rep_s_unit(
            up,
            cname,
            &pkey,
            &prefix,
            usrc,
            upf,
            &deltas,
            &frefs,
            input.config.max_unit_tokens,
        );
        units.push(unit);
    }

    Arm0Output {
        preparer_version: PREPARER_VERSION.to_string(),
        findings: all_findings,
        symbol_delta,
        prefixes,
        units,
        edited_rust_files: edited_files_sorted.len(),
        edited_rust_lines,
        untouched_flagged_files: untouched_hits.len(),
    }
}

#[cfg(test)]
mod tests;
