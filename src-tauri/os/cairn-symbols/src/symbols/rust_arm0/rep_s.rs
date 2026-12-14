//! Byte-stable `(crate, base_tree_oid)` KV-cache prefix builder and compact
//! Rep S prompt-unit assembly.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use regex::Regex;
use serde::{Deserialize, Serialize};

use super::analysis::{Arm0Finding, DiffHunks};
use super::cargo_graph::{CrateInfo, WorkspaceLayout};
use super::deltas::{is_common_fn_name, ApiDeltas};
use super::parser::{is_test_only_path, parse_rust_file, truncate_chars, ParsedRustFile};
use super::scrub::scrub;

pub const DEFAULT_MAX_UNIT_TOKENS: usize = 34_000;
pub const DEFAULT_MAX_PREFIX_BYTES: usize = 7_500;
pub const DEFAULT_MAX_ENCLOSING_BYTES: usize = 16_000;
pub const DEFAULT_MAX_UNTOUCHED_PER_PATCH: usize = 12;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RepSRole {
    Edited,
    UntouchedReverseImporter,
}

/// One Rep S scoring unit (an edited file chunk or a flagged untouched reverse-importer file).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RepSUnit {
    pub unit_id: String,
    pub path: String,
    pub crate_name: String,
    pub role: RepSRole,
    pub prefix_key: String,
    pub prefix: String,
    pub suffix: String,
    pub prefix_tokens: usize,
    pub suffix_tokens: usize,
    pub total_tokens: usize,
    pub has_arm0_findings: bool,
    pub in_test_code: bool,
}

/// Conservative UTF-8 token estimator matching `prepare.py` (`ceil(bytes / 3)`).
pub fn est_tokens(text: &str) -> usize {
    let bytes = text.len();
    bytes.div_ceil(3)
}

/// Build a byte-stable crate prefix keyed by `(crate_name, base_tree_oid, workspace_lints_hash_short)`.
///
/// Two evaluations sharing the exact same crate tree and workspace lints are
/// guaranteed to produce byte-identical `(prefix_key, prefix_text)` for KV-cache reuse.
pub fn build_crate_prefix(
    crate_name: &str,
    base_tree_oid: &str,
    base_layout: &WorkspaceLayout,
    crate_base_sources: Option<&BTreeMap<String, String>>,
    max_prefix_bytes: usize,
) -> (String, String) {
    let tree_short16: String = base_tree_oid.chars().take(16).collect();
    let tree_short12: String = base_tree_oid.chars().take(12).collect();
    let lints_hash = base_layout.workspace_lints_hash_short();
    let prefix_key = format!("{crate_name}:{tree_short16}:{}", &lints_hash[..8]);

    let Some(cinfo) = base_layout.crates.get(crate_name) else {
        let text = scrub(&format!(
            "# Crate Prefix: {crate_name} (tree {tree_short12})\n(manifest unavailable)"
        ));
        return (prefix_key, text);
    };

    let mut lines: Vec<String> = Vec::new();
    lines.push(format!(
        "# Crate Prefix: {} (tree {tree_short12})",
        cinfo.raw_name
    ));
    lines.push(format!(
        "[package] name = \"{}\" ({})",
        cinfo.raw_name, cinfo.manifest_path
    ));
    let deps_list: Vec<&str> = cinfo.deps.iter().take(60).map(String::as_str).collect();
    if !deps_list.is_empty() {
        lines.push(format!("deps: {}", deps_list.join(", ")));
    }
    let dev_only: Vec<&str> = cinfo
        .dev_deps
        .iter()
        .filter(|d| !cinfo.deps.contains(*d))
        .take(40)
        .map(String::as_str)
        .collect();
    if !dev_only.is_empty() {
        lines.push(format!("dev-deps: {}", dev_only.join(", ")));
    }
    let feat_list: Vec<&str> = cinfo.features.iter().take(30).map(String::as_str).collect();
    if !feat_list.is_empty() {
        lines.push(format!("features: {}", feat_list.join(", ")));
    }
    if !base_layout.workspace_lints_text.is_empty() {
        lines.push(format!(
            "workspace.lints: {}",
            truncate_chars(&base_layout.workspace_lints_text, 900)
        ));
    }

    lines.push("## Crate Public API Outline (base)".to_string());
    let mut cur_bytes: usize = lines.iter().map(|l| l.len() + 1).sum();

    if let Some(sources) = crate_base_sources {
        let src_prefix = format!("{}/", WorkspaceLayout::crate_src_dir(cinfo));
        let mut src_files: Vec<(&String, &String)> = sources
            .iter()
            .filter(|(p, _)| p.starts_with(&src_prefix) && !is_test_only_path(p))
            .collect();
        src_files.sort_by(|(a, _), (b, _)| {
            let a_root = !(a.ends_with("/lib.rs") || a.ends_with("/mod.rs"));
            let b_root = !(b.ends_with("/lib.rs") || b.ends_with("/mod.rs"));
            let a_depth = a.bytes().filter(|&c| c == b'/').count();
            let b_depth = b.bytes().filter(|&c| c == b'/').count();
            a_root
                .cmp(&b_root)
                .then_with(|| a_depth.cmp(&b_depth))
                .then_with(|| a.cmp(b))
        });

        for (fpath, fsrc) in src_files.into_iter().take(24) {
            if cur_bytes >= max_prefix_bytes {
                break;
            }
            let pf = parse_rust_file(fsrc);
            let mut sigs: Vec<String> = Vec::new();
            for s in &pf.structs {
                if !s.vis.is_public() || s.in_cfg_test {
                    continue;
                }
                let sig = if !s.fields.is_empty() {
                    let shown: Vec<&str> = s.fields.iter().take(10).map(String::as_str).collect();
                    format!("pub struct {} {{ {} }}", s.name, shown.join(", "))
                } else if let Some(arity) = s.tuple_arity {
                    format!("pub struct {}({arity} fields);", s.name)
                } else {
                    format!("pub struct {};", s.name)
                };
                sigs.push(sig);
                if sigs.len() >= 25 {
                    break;
                }
            }
            if sigs.len() < 25 {
                for e in &pf.enums {
                    if !e.vis.is_public() || e.in_cfg_test {
                        continue;
                    }
                    let vars: Vec<&str> = e
                        .variants
                        .iter()
                        .take(12)
                        .map(|v| v.name.as_str())
                        .collect();
                    sigs.push(format!("pub enum {} {{ {} }}", e.name, vars.join(", ")));
                    if sigs.len() >= 25 {
                        break;
                    }
                }
            }
            if sigs.len() < 25 {
                for f in &pf.fns {
                    if !f.vis.is_public() || f.in_cfg_test || f.is_test_fn || f.is_trait_impl {
                        continue;
                    }
                    let owner = f
                        .owner_type
                        .as_deref()
                        .map(|o| format!("{o}::"))
                        .unwrap_or_default();
                    sigs.push(format!("{owner}{}", truncate_chars(&f.header_line, 140)));
                    if sigs.len() >= 25 {
                        break;
                    }
                }
            }
            if sigs.is_empty() {
                continue;
            }
            let mut block = format!("### {fpath}\n{}", sigs.join("\n"));
            if cur_bytes + block.len() + 1 > max_prefix_bytes {
                let rem = max_prefix_bytes.saturating_sub(cur_bytes);
                if rem > 120 {
                    block = truncate_utf8_bytes(&block, rem);
                    lines.push(block);
                }
                break;
            }
            cur_bytes += block.len() + 1;
            lines.push(block);
        }
    }

    (prefix_key, scrub(&lines.join("\n")))
}

/// Extract compact enclosing leaf items (never whole `impl`/`mod`/`trait` bodies),
/// windowing spans > 6,000 bytes to lines `0..15` plus `±8` around changed lines.
pub fn extract_compact_enclosing(
    source: &str,
    pf: &ParsedRustFile,
    changed_lines: &BTreeSet<usize>,
    max_bytes: usize,
) -> String {
    if changed_lines.is_empty() || source.is_empty() {
        return String::new();
    }
    let mut chosen: Vec<&super::parser::LeafSpan> = Vec::new();
    let mut seen: BTreeSet<(usize, usize)> = BTreeSet::new();

    for &ln in changed_lines {
        let best = pf
            .leaf_spans
            .iter()
            .filter(|s| s.start_line <= ln && ln <= s.end_line)
            .min_by_key(|s| s.end_byte.saturating_sub(s.start_byte));
        if let Some(span) = best {
            if seen.insert((span.start_byte, span.end_byte)) {
                chosen.push(span);
            }
        }
    }
    chosen.sort_by_key(|s| s.start_byte);

    let mut blocks: Vec<String> = Vec::new();
    let mut cur_bytes = 0usize;

    for span in chosen {
        let Some(raw) = source.get(span.start_byte..span.end_byte) else {
            continue;
        };
        let snippet = if raw.len() > 6_000 {
            let span_lines: Vec<&str> = raw.lines().collect();
            let mut keep: BTreeSet<usize> = (0..span_lines.len().min(15)).collect();
            for &cl in changed_lines {
                if cl >= span.start_line && cl <= span.end_line {
                    let rel = cl - span.start_line;
                    let lo = rel.saturating_sub(8);
                    let hi = (rel + 8).min(span_lines.len().saturating_sub(1));
                    for idx in lo..=hi {
                        keep.insert(idx);
                    }
                }
            }
            let mut w_out: Vec<String> = Vec::new();
            let mut prev: Option<usize> = None;
            for idx in keep {
                if let Some(p) = prev {
                    if idx > p + 1 {
                        w_out.push(format!("    // ... ({} lines omitted) ...", idx - p - 1));
                    }
                }
                if let Some(line_txt) = span_lines.get(idx) {
                    w_out.push((*line_txt).to_string());
                }
                prev = Some(idx);
            }
            w_out.join("\n")
        } else {
            raw.to_string()
        };

        let mut hdr = String::new();
        if !span.enclosing_header.is_empty() {
            hdr.push_str(&format!("// In {}\n", span.enclosing_header));
        }
        hdr.push_str(&format!("// lines {}-{}\n", span.start_line, span.end_line));
        let block = format!("{hdr}{snippet}");
        if cur_bytes + block.len() + 2 > max_bytes {
            break;
        }
        cur_bytes += block.len() + 2;
        blocks.push(block);
    }

    blocks.join("\n\n")
}

/// Extract the file's `use` lines up to `max_bytes` (2,400 default).
pub fn extract_use_block(source: &str, pf: &ParsedRustFile, max_bytes: usize) -> String {
    let lines: Vec<&str> = source.lines().collect();
    let mut seen = BTreeSet::new();
    let mut out = Vec::new();
    let mut cur = 0usize;
    for u in &pf.uses {
        if u.line == 0 || u.line > lines.len() || !seen.insert(u.line) {
            continue;
        }
        let txt = lines[u.line - 1];
        if cur + txt.len() + 1 > max_bytes {
            break;
        }
        out.push(txt);
        cur += txt.len() + 1;
    }
    out.join("\n")
}

/// Extract focused `-12/+16` line windows around flagged sites in an untouched file (10KB cap).
pub fn extract_untouched_context(
    source: &str,
    findings: &[&Arm0Finding],
    max_bytes: usize,
) -> String {
    let lines: Vec<&str> = source.lines().collect();
    if lines.is_empty() {
        return String::new();
    }
    let mut keep = BTreeSet::new();
    for f in findings {
        let lo = f.line.saturating_sub(12).max(1);
        let hi = (f.line + 16).min(lines.len());
        for ln in lo..=hi {
            keep.insert(ln);
        }
    }
    let mut out = Vec::new();
    let mut prev: Option<usize> = None;
    let mut cur = 0usize;
    for ln in keep {
        if let Some(p) = prev {
            if ln > p + 1 {
                out.push("...".to_string());
            }
        }
        let row = format!("{ln:5} | {}", lines[ln - 1]);
        if cur + row.len() + 1 > max_bytes {
            break;
        }
        cur += row.len() + 1;
        out.push(row);
        prev = Some(ln);
    }
    out.join("\n")
}

/// Parsed base/head ASTs and owning crate for one edited file.
pub struct EditedParsedEntry {
    pub base: Option<ParsedRustFile>,
    pub head: Option<ParsedRustFile>,
    pub crate_info: Option<CrateInfo>,
}

/// Map of edited file path -> parsed base/head ASTs and owning crate.
pub type EditedParsedMap = BTreeMap<String, EditedParsedEntry>;

/// Collect bounded 1-hop signatures of other edited-patch definitions referenced in added lines.
pub fn one_hop_signatures(
    added_lines: &[(usize, String)],
    edited_parsed: &EditedParsedMap,
    self_path: &str,
    max_bytes: usize,
) -> String {
    if added_lines.is_empty() {
        return String::new();
    }
    static IDENT_RE: OnceLock<Regex> = OnceLock::new();
    let ident_re = IDENT_RE.get_or_init(|| Regex::new(r"\b[A-Za-z_][A-Za-z0-9_]*\b").unwrap());
    let mut idents = BTreeSet::new();
    for (_, txt) in added_lines {
        for m in ident_re.find_iter(txt) {
            idents.insert(m.as_str());
        }
    }
    if idents.is_empty() {
        return String::new();
    }

    let mut sigs = Vec::new();
    let mut cur = 0usize;
    for (other_path, entry) in edited_parsed {
        if other_path == self_path {
            continue;
        }
        let Some(hpf) = entry.head.as_ref() else {
            continue;
        };
        for s in &hpf.structs {
            if !s.in_cfg_test && idents.contains(s.name.as_str()) {
                let fields: Vec<&str> = s.fields.iter().take(10).map(String::as_str).collect();
                let line = format!(
                    "{other_path}: struct {} {{ {} }}",
                    s.name,
                    fields.join(", ")
                );
                if cur + line.len() < max_bytes {
                    cur += line.len() + 1;
                    sigs.push(line);
                }
            }
        }
        for e in &hpf.enums {
            if !e.in_cfg_test && idents.contains(e.name.as_str()) {
                let vars: Vec<&str> = e
                    .variants
                    .iter()
                    .take(10)
                    .map(|v| v.name.as_str())
                    .collect();
                let line = format!("{other_path}: enum {} {{ {} }}", e.name, vars.join(", "));
                if cur + line.len() < max_bytes {
                    cur += line.len() + 1;
                    sigs.push(line);
                }
            }
        }
        for f in &hpf.fns {
            if !f.in_cfg_test
                && !f.is_test_fn
                && !is_common_fn_name(&f.name)
                && idents.contains(f.name.as_str())
            {
                let owner = f
                    .owner_type
                    .as_deref()
                    .map(|o| format!("{o}::"))
                    .unwrap_or_default();
                let line = format!(
                    "{other_path}: {owner}{}",
                    truncate_chars(&f.header_line, 140)
                );
                if cur + line.len() < max_bytes {
                    cur += line.len() + 1;
                    sigs.push(line);
                }
            }
        }
    }
    sigs.join("\n")
}

/// Split a large unified diff cleanly along `@@` hunk boundaries.
pub fn chunk_diff(diff_text: &str, max_bytes: usize) -> Vec<String> {
    if diff_text.len() <= max_bytes {
        return vec![diff_text.to_string()];
    }
    let mut header = String::new();
    let mut hunks: Vec<String> = Vec::new();
    let mut cur_hunk = String::new();
    let mut in_hunks = false;

    for line in diff_text.split_inclusive('\n') {
        if line.starts_with("@@ ") {
            if !cur_hunk.is_empty() {
                hunks.push(std::mem::take(&mut cur_hunk));
            }
            in_hunks = true;
            cur_hunk.push_str(line);
        } else if in_hunks {
            cur_hunk.push_str(line);
        } else {
            header.push_str(line);
        }
    }
    if !cur_hunk.is_empty() {
        hunks.push(cur_hunk);
    }
    if hunks.is_empty() {
        return vec![truncate_utf8_bytes(diff_text, max_bytes)];
    }

    let mut chunks = Vec::new();
    let mut cur = header.clone();
    for h in hunks {
        if cur.len() + h.len() > max_bytes && cur.len() > header.len() {
            chunks.push(cur);
            cur = header.clone();
        }
        if header.len() + h.len() > max_bytes {
            let room = max_bytes.saturating_sub(header.len()).max(512);
            let mut offset = 0;
            while offset < h.len() {
                let end = floor_char_boundary(&h, (offset + room).min(h.len()));
                if end == offset {
                    break;
                }
                chunks.push(format!("{header}{}", &h[offset..end]));
                offset = end;
            }
            cur = header.clone();
        } else {
            cur.push_str(&h);
        }
    }
    if cur.len() > header.len() || chunks.is_empty() {
        chunks.push(cur);
    }
    chunks
}

/// Build Rep S units for an edited file (one per hunk chunk).
#[allow(clippy::too_many_arguments)]
pub fn build_edited_rep_s_units(
    path: &str,
    crate_name: &str,
    prefix_key: &str,
    prefix: &str,
    head_src: &str,
    head_pf: Option<&ParsedRustFile>,
    unified_diff: &str,
    hunks: &DiffHunks,
    edited_parsed: &EditedParsedMap,
    deltas: &ApiDeltas,
    file_findings: &[&Arm0Finding],
    untouched_summary: &str,
    max_unit_tokens: usize,
    max_enclosing_bytes: usize,
) -> Vec<RepSUnit> {
    let max_unit_bytes = max_unit_tokens * 3;
    let max_suffix_bytes = max_unit_bytes
        .saturating_sub(prefix.len() + 2048)
        .max(8_000);

    let fdiff = scrub(unified_diff);
    let api_delta_txt = deltas.render_summary();
    let use_blk = head_pf
        .map(|pf| scrub(&extract_use_block(head_src, pf, 2_400)))
        .unwrap_or_default();
    let enclosing = head_pf
        .map(|pf| {
            scrub(&extract_compact_enclosing(
                head_src,
                pf,
                &hunks.new_changed,
                max_enclosing_bytes,
            ))
        })
        .unwrap_or_default();
    let hop = scrub(&one_hop_signatures(
        &hunks.added_lines,
        edited_parsed,
        path,
        1_800,
    ));

    let find_txt: String = file_findings
        .iter()
        .take(20)
        .map(|f| {
            format!(
                "- L{} [{}/{}] {}",
                f.line,
                f.category.as_str(),
                f.code,
                f.detail
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let mut header_parts = vec![format!(
        "## File: {path} (role: EDITED, crate: {crate_name})"
    )];
    if !api_delta_txt.is_empty() {
        header_parts.push(format!("### Patch API Delta\n{api_delta_txt}"));
    }
    if !find_txt.is_empty() {
        header_parts.push(format!(
            "### Distilled Symbolic Findings (this file)\n{find_txt}"
        ));
    }
    if !untouched_summary.is_empty() {
        header_parts.push(format!(
            "### Candidate Omissions (untouched files)\n{untouched_summary}"
        ));
    }
    if !use_blk.is_empty() {
        header_parts.push(format!("### File Imports\n```rust\n{use_blk}\n```"));
    }
    if !hop.is_empty() {
        header_parts.push(format!(
            "### 1-Hop Edited Callee Signatures\n```rust\n{hop}\n```"
        ));
    }
    let meta_block = header_parts.join("\n\n");

    let rem_budget = max_suffix_bytes
        .saturating_sub(meta_block.len() + 512)
        .max(8_000);
    let diff_budget = rem_budget
        .saturating_sub(enclosing.len().min(rem_budget / 2))
        .max(6_000);
    let s_diff_chunks = chunk_diff(&fdiff, diff_budget);
    let max_chunk_len = s_diff_chunks.iter().map(String::len).max().unwrap_or(0);
    let enc_budget = rem_budget.saturating_sub(max_chunk_len + 256);
    let enc_clipped = if enc_budget > 200 {
        truncate_utf8_bytes(&enclosing, enc_budget)
    } else {
        String::new()
    };

    let n_chunks = s_diff_chunks.len().max(1);
    let has_arm0_findings = !file_findings.is_empty();
    let in_test_code = is_test_only_path(path)
        || (!file_findings.is_empty() && file_findings.iter().all(|f| f.in_test_code));

    let mut units = Vec::with_capacity(n_chunks);
    for (ci_idx, s_diff_part) in s_diff_chunks.into_iter().enumerate() {
        let unit_id = if n_chunks == 1 {
            path.to_string()
        } else {
            format!("{path}#chunk{}", ci_idx + 1)
        };
        let mut suf_parts = vec![meta_block.clone()];
        if ci_idx == 0 && !enc_clipped.is_empty() {
            suf_parts.push(format!(
                "### Enclosing Changed Items (head)\n```rust\n{enc_clipped}\n```"
            ));
        }
        suf_parts.push(format!(
            "### Unified Diff (chunk {}/{n_chunks})\n```diff\n{s_diff_part}\n```",
            ci_idx + 1
        ));
        let mut suffix = suf_parts.join("\n\n");
        let max_total_bytes = max_unit_tokens * 3;
        if prefix.len() + 2 + suffix.len() > max_total_bytes && suffix.len() > 2_000 {
            let allowed_suf = max_total_bytes.saturating_sub(prefix.len() + 32).max(2_000);
            suffix = format!(
                "{}\n... [truncated to budget]",
                truncate_utf8_bytes(&suffix, allowed_suf)
            );
        }
        let prefix_tokens = est_tokens(prefix);
        let suffix_tokens = est_tokens(&suffix);
        let total_tokens = est_tokens(&format!("{prefix}\n\n{suffix}"));
        units.push(RepSUnit {
            unit_id,
            path: path.to_string(),
            crate_name: crate_name.to_string(),
            role: RepSRole::Edited,
            prefix_key: prefix_key.to_string(),
            prefix: prefix.to_string(),
            suffix,
            prefix_tokens,
            suffix_tokens,
            total_tokens,
            has_arm0_findings,
            in_test_code,
        });
    }
    units
}

/// Build the single Rep S unit for a flagged untouched reverse-importer file.
#[allow(clippy::too_many_arguments)]
pub fn build_untouched_rep_s_unit(
    path: &str,
    crate_name: &str,
    prefix_key: &str,
    prefix: &str,
    head_src: &str,
    head_pf: Option<&ParsedRustFile>,
    deltas: &ApiDeltas,
    file_findings: &[&Arm0Finding],
    max_unit_tokens: usize,
) -> RepSUnit {
    let api_delta_txt = deltas.render_summary();
    let use_blk = head_pf
        .map(|pf| scrub(&extract_use_block(head_src, pf, 2_400)))
        .unwrap_or_default();
    let ctx_blk = scrub(&extract_untouched_context(head_src, file_findings, 10_000));
    let find_txt: String = file_findings
        .iter()
        .take(12)
        .map(|f| {
            format!(
                "- L{} [{}/{}] {}",
                f.line,
                f.category.as_str(),
                f.code,
                f.detail
            )
        })
        .collect::<Vec<_>>()
        .join("\n");

    let mut suf_parts = vec![
        format!("## File: {path} (role: UNTOUCHED_REVERSE_IMPORTER, crate: {crate_name})"),
        "This file was NOT edited by the patch, but static AST analysis flagged candidate omission(s) caused by the patch's API changes below.".to_string(),
    ];
    if !api_delta_txt.is_empty() {
        suf_parts.push(format!("### Patch API Delta\n{api_delta_txt}"));
    }
    suf_parts.push(format!("### Candidate Omissions Flagged Here\n{find_txt}"));
    if !use_blk.is_empty() {
        suf_parts.push(format!("### File Imports\n```rust\n{use_blk}\n```"));
    }
    if !ctx_blk.is_empty() {
        suf_parts.push(format!(
            "### Flagged Sites in Untouched File (head)\n```rust\n{ctx_blk}\n```"
        ));
    }

    let mut suffix = suf_parts.join("\n\n");
    let max_total_bytes = max_unit_tokens * 3;
    if prefix.len() + 2 + suffix.len() > max_total_bytes && suffix.len() > 2_000 {
        let allowed_suf = max_total_bytes.saturating_sub(prefix.len() + 32).max(2_000);
        suffix = format!(
            "{}\n... [truncated to budget]",
            truncate_utf8_bytes(&suffix, allowed_suf)
        );
    }

    let in_test_code = is_test_only_path(path)
        || (!file_findings.is_empty() && file_findings.iter().all(|f| f.in_test_code));
    let prefix_tokens = est_tokens(prefix);
    let suffix_tokens = est_tokens(&suffix);
    let total_tokens = est_tokens(&format!("{prefix}\n\n{suffix}"));

    RepSUnit {
        unit_id: format!("{path}#untouched"),
        path: path.to_string(),
        crate_name: crate_name.to_string(),
        role: RepSRole::UntouchedReverseImporter,
        prefix_key: prefix_key.to_string(),
        prefix: prefix.to_string(),
        suffix,
        prefix_tokens,
        suffix_tokens,
        total_tokens,
        has_arm0_findings: !file_findings.is_empty(),
        in_test_code,
    }
}

fn truncate_utf8_bytes(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_string();
    }
    let end = floor_char_boundary(text, max_bytes);
    text[..end].to_string()
}

fn floor_char_boundary(text: &str, mut index: usize) -> usize {
    if index >= text.len() {
        return text.len();
    }
    while index > 0 && !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}
