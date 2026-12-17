//! Arm-0 deterministic symbolic analysis: omission scans, edited-file import/lint
//! ledger, and all four `cairn/9302` AST edge-case fixes.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::OnceLock;

use ast_grep_language::SupportLang;
use regex::Regex;
use serde::{Deserialize, Serialize};

use crate::symbols::engine::{parse, SymbolNode};

use super::cargo_graph::{CrateInfo, WorkspaceLayout};
use super::deltas::{
    is_common_fn_name, ApiDeltas, EnumDelta, FnArityDelta, RemovedSymbol, StructDelta,
};
use super::parser::{
    is_test_only_path, parse_attr_flags, parse_rust_file, AttrFlags, ParsedRustFile, StructInfo,
    UseInfo, Visibility,
};

pub const STD_CRATES: &[&str] = &[
    "std",
    "core",
    "alloc",
    "proc_macro",
    "test",
    "crate",
    "self",
    "super",
];

pub const COMMON_STD_TRAITS: &[&str] = &[
    "Write",
    "Read",
    "BufRead",
    "Seek",
    "Display",
    "Debug",
    "Clone",
    "Copy",
    "Default",
    "PartialEq",
    "Eq",
    "PartialOrd",
    "Ord",
    "Hash",
    "From",
    "Into",
    "TryFrom",
    "TryInto",
    "AsRef",
    "AsMut",
    "Borrow",
    "BorrowMut",
    "Deref",
    "DerefMut",
    "Iterator",
    "IntoIterator",
    "FromIterator",
    "Extend",
    "Drop",
    "Future",
    "Stream",
    "Sink",
    "AsyncRead",
    "AsyncWrite",
    "AsyncReadExt",
    "AsyncWriteExt",
    "AsyncBufReadExt",
    "StreamExt",
    "TryStreamExt",
    "FutureExt",
    "TryFutureExt",
    "Serialize",
    "Deserialize",
    "Serializer",
    "Deserializer",
    "FromStr",
    "ToString",
    "Error",
    "Context",
    "WrapErr",
    "OsStrExt",
    "OsStringExt",
    "PathExt",
    "CommandExt",
    "PermissionsExt",
    "MetadataExt",
    "OpenOptionsExt",
    "FileExt",
    "FmtWrite",
    "IoWrite",
    "IoRead",
    "BufMut",
    "Buf",
    "Service",
    "Layer",
    "IntoResponse",
    "FromRequest",
    "FromRequestParts",
    "Instrument",
    "Rng",
    "RngCore",
    "SeedableRng",
    "Digest",
    "Hasher",
    "BitOr",
    "BitAnd",
    "Add",
    "Sub",
    "Mul",
    "Div",
    "Index",
    "IndexMut",
    "Fn",
    "FnMut",
    "FnOnce",
    "Send",
    "Sync",
    "Unpin",
    "Any",
    "ToOwned",
    "IntoFuture",
    "DoubleEndedIterator",
    "ExactSizeIterator",
    "FusedIterator",
    "Peekable",
    "Itertools",
    "Rayon",
    "ParallelIterator",
    "IntoParallelIterator",
    "IntoParallelRefIterator",
    "SubsecNanos",
    "Timelike",
    "Datelike",
    "TimeZone",
    "Offset",
    "RowIndex",
];

/// Macros whose token trees are DSLs/templates rather than Rust value expressions.
const NON_EXPR_MACROS: &[&str] = &[
    "macro_rules",
    "quote",
    "sql",
    "format",
    "println",
    "eprintln",
    "print",
    "eprint",
    "write",
    "writeln",
    "json",
    "cfg",
    "cfg_if",
    "html",
    "css",
    "include_str",
    "include_bytes",
    "concat",
    "panic",
    "bail",
    "anyhow",
    "error",
    "warn",
    "info",
    "debug",
    "trace",
    "regex",
];

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FindingCategory {
    Compile,
    Lint,
}

impl FindingCategory {
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Compile => "compile",
            Self::Lint => "lint",
        }
    }
}

/// One deterministic Arm-0 symbolic finding.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Arm0Finding {
    pub code: String,
    pub category: FindingCategory,
    pub path: String,
    pub crate_name: String,
    pub line: usize,
    pub detail: String,
    pub severity: f64,
    pub in_test_code: bool,
    pub is_unedited_reverse_importer: bool,
    /// Resolved originating API delta source file when uniquely identified by AST/import scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_source_path: Option<String>,
    /// Resolved originating API delta crate when uniquely identified by AST/import scope.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_crate_name: Option<String>,
}

/// Parse a file's unified diff into `(old_changed_lines, new_changed_lines, added_lines)`.
#[derive(Debug, Clone, Default)]
pub struct DiffHunks {
    pub old_changed: BTreeSet<usize>,
    pub new_changed: BTreeSet<usize>,
    pub added_lines: Vec<(usize, String)>,
}

fn hunk_re() -> &'static Regex {
    static RE: OnceLock<Regex> = OnceLock::new();
    RE.get_or_init(|| Regex::new(r"^@@ -(\d+)(?:,(\d+))? \+(\d+)(?:,(\d+))? @@").unwrap())
}

pub fn parse_diff_hunks(diff_text: &str) -> DiffHunks {
    let mut out = DiffHunks::default();
    let mut old_ln = 0usize;
    let mut new_ln = 0usize;
    let mut in_hunk = false;

    for line in diff_text.lines() {
        if let Some(caps) = hunk_re().captures(line) {
            old_ln = caps[1].parse().unwrap_or(0);
            new_ln = caps[3].parse().unwrap_or(0);
            in_hunk = true;
            continue;
        }
        if !in_hunk {
            continue;
        }
        if line.starts_with("+++ ") || line.starts_with("--- ") || line.starts_with("diff --git ") {
            in_hunk = false;
            continue;
        }
        if let Some(rest) = line.strip_prefix('+') {
            out.new_changed.insert(new_ln);
            out.added_lines.push((new_ln, rest.to_string()));
            new_ln += 1;
        } else if line.starts_with('-') {
            out.old_changed.insert(old_ln);
            old_ln += 1;
        } else if line.starts_with(' ') {
            old_ln += 1;
            new_ln += 1;
        }
    }
    out
}

/// Scan a file (edited or untouched reverse-importer) for API omission bugs:
/// `E0063`/`E0560` struct literals, `E0027`/`E0026` struct patterns, `E0004`
/// non-exhaustive matches (including function-scoped aliases and `or_pattern`s),
/// `E0061` call arity mismatches, `E0599` removed symbol references, and (for
/// edited files) cross-crate unmodified struct literal `E0063` omissions.
#[allow(clippy::too_many_arguments)]
pub fn scan_file_for_omissions(
    path: &str,
    src: &str,
    pf: &ParsedRustFile,
    cinfo: Option<&CrateInfo>,
    layout: &WorkspaceLayout,
    deltas: &ApiDeltas,
    is_unedited_reverse_importer: bool,
    new_changed_lines: Option<&BTreeSet<usize>>,
    head_module_sources: &BTreeMap<String, String>,
    parsed_cache: &mut BTreeMap<String, ParsedRustFile>,
) -> Vec<Arm0Finding> {
    let crate_name = cinfo.map(|c| c.name.as_str()).unwrap_or("unknown");
    let in_test_file = is_test_only_path(path);

    // Filter deltas to those whose defining crate reaches `crate_name` via
    // TRANSITIVE reverse dependencies (closing the 3-crate re-export gap).
    let relevant_structs: Vec<&StructDelta> = deltas
        .structs
        .iter()
        .filter(|d| crate_reaches(layout, &d.crate_name, crate_name))
        .collect();
    let relevant_enums: Vec<&EnumDelta> = deltas
        .enums
        .iter()
        .filter(|d| crate_reaches(layout, &d.crate_name, crate_name))
        .collect();
    let relevant_fns: Vec<&FnArityDelta> = deltas
        .fn_arities
        .iter()
        .filter(|d| crate_reaches(layout, &d.crate_name, crate_name))
        .collect();
    let relevant_removed: Vec<&RemovedSymbol> = deltas
        .removed
        .iter()
        .filter(|r| crate_reaches(layout, &r.crate_name, crate_name))
        .collect();

    let check_cross_crate_lits =
        !is_unedited_reverse_importer && new_changed_lines.is_some_and(|lines| !lines.is_empty());

    // Fast pre-filter when there are no cross-crate literal checks to run.
    if !check_cross_crate_lits {
        let mut any_hit = false;
        for d in &relevant_structs {
            let leaf = d.name.rsplit("::").next().unwrap_or(&d.name);
            if src.contains(leaf) {
                any_hit = true;
                break;
            }
        }
        if !any_hit {
            for d in &relevant_enums {
                if src.contains(&d.name) {
                    any_hit = true;
                    break;
                }
            }
        }
        if !any_hit {
            for d in &relevant_fns {
                if src.contains(&d.name) {
                    any_hit = true;
                    break;
                }
            }
        }
        if !any_hit {
            for r in &relevant_removed {
                if src.contains(&r.name) {
                    any_hit = true;
                    break;
                }
            }
        }
        if !any_hit {
            return Vec::new();
        }
    }

    // Build lookup maps keyed by leaf name / qualified name.
    let mut struct_by_name: BTreeMap<&str, Vec<&StructDelta>> = BTreeMap::new();
    for d in &relevant_structs {
        struct_by_name.entry(d.name.as_str()).or_default().push(d);
        if let Some((_, var)) = d.name.split_once("::") {
            struct_by_name.entry(var).or_default().push(d);
        }
    }
    let mut enum_by_name: BTreeMap<&str, Vec<&EnumDelta>> = BTreeMap::new();
    for d in &relevant_enums {
        enum_by_name.entry(d.name.as_str()).or_default().push(d);
    }
    let mut method_deltas: BTreeMap<&str, Vec<&FnArityDelta>> = BTreeMap::new();
    let mut free_or_assoc_deltas: BTreeMap<&str, Vec<&FnArityDelta>> = BTreeMap::new();
    for d in &relevant_fns {
        if d.has_self {
            method_deltas.entry(d.name.as_str()).or_default().push(d);
        } else {
            free_or_assoc_deltas
                .entry(d.name.as_str())
                .or_default()
                .push(d);
        }
    }
    let mut removed_by_pair: BTreeMap<(&str, &str), Vec<&RemovedSymbol>> = BTreeMap::new();
    for r in &relevant_removed {
        if let Some(ref owner) = r.owner {
            removed_by_pair
                .entry((owner.as_str(), r.name.as_str()))
                .or_default()
                .push(r);
        }
    }

    let ast = parse(src, SupportLang::Rust);
    let root = ast.root();
    let mut raw_findings: Vec<Arm0Finding> = Vec::new();

    let mut ctx = OmissionCtx {
        path,
        crate_name,
        cinfo,
        layout,
        pf,
        in_test_file,
        is_unedited_reverse_importer,
        new_changed_lines,
        check_cross_crate_lits,
        struct_by_name: &struct_by_name,
        enum_by_name: &enum_by_name,
        method_deltas: &method_deltas,
        free_or_assoc_deltas: &free_or_assoc_deltas,
        removed_by_pair: &removed_by_pair,
        head_module_sources,
        parsed_cache,
        findings: &mut raw_findings,
    };

    walk_for_omissions(&root, None, false, 0, &mut ctx);
    dedup_findings(raw_findings)
}

struct OmissionCtx<'a> {
    path: &'a str,
    crate_name: &'a str,
    cinfo: Option<&'a CrateInfo>,
    layout: &'a WorkspaceLayout,
    pf: &'a ParsedRustFile,
    in_test_file: bool,
    is_unedited_reverse_importer: bool,
    new_changed_lines: Option<&'a BTreeSet<usize>>,
    check_cross_crate_lits: bool,
    struct_by_name: &'a BTreeMap<&'a str, Vec<&'a StructDelta>>,
    enum_by_name: &'a BTreeMap<&'a str, Vec<&'a EnumDelta>>,
    method_deltas: &'a BTreeMap<&'a str, Vec<&'a FnArityDelta>>,
    free_or_assoc_deltas: &'a BTreeMap<&'a str, Vec<&'a FnArityDelta>>,
    removed_by_pair: &'a BTreeMap<(&'a str, &'a str), Vec<&'a RemovedSymbol>>,
    head_module_sources: &'a BTreeMap<String, String>,
    parsed_cache: &'a mut BTreeMap<String, ParsedRustFile>,
    findings: &'a mut Vec<Arm0Finding>,
}

fn walk_for_omissions(
    node: &SymbolNode<'_>,
    self_type: Option<&str>,
    in_test_scope: bool,
    line_offset: usize,
    ctx: &mut OmissionCtx<'_>,
) {
    let children: Vec<SymbolNode<'_>> = node.children().collect();
    for (idx, ch) in children.iter().enumerate() {
        let mut child_test = in_test_scope;
        if is_attr_bearing_item(ch.kind().as_ref()) {
            let mut flags = AttrFlags::default();
            let mut j = idx;
            while j > 0 {
                j -= 1;
                if children[j].kind().as_ref() == "attribute_item" {
                    parse_attr_flags(children[j].text().as_ref(), &mut flags);
                } else if children[j].kind().as_ref() == "line_comment" {
                    continue;
                } else {
                    break;
                }
            }
            if flags.is_cfg_test || flags.is_test_fn {
                child_test = true;
            }
        }

        let child_self_owned: Option<String>;
        let child_self: Option<&str> = if ch.kind().as_ref() == "impl_item" {
            child_self_owned = ch
                .field("type")
                .map(|t| super::parser::extract_base_type_name(t.text().as_ref()))
                .filter(|s| !s.is_empty());
            child_self_owned.as_deref()
        } else {
            self_type
        };

        let line = line_offset + ch.start_pos().line() + 1;
        let in_test_code = ctx.in_test_file || child_test;

        match ch.kind().as_ref() {
            "struct_expression" => {
                check_struct_expression(ch, line, child_self, in_test_code, ctx);
            }
            "struct_pattern" => {
                check_struct_pattern(ch, line, child_self, in_test_code, ctx);
            }
            "match_expression" => {
                check_match_expression(ch, line, in_test_code, ctx);
            }
            "call_expression" => {
                check_call_expression(ch, line, child_self, in_test_code, ctx);
            }
            "scoped_identifier" | "scoped_type_identifier" => {
                check_removed_scoped_ref(ch, line, in_test_code, ctx);
            }
            "macro_invocation" => {
                check_macro_struct_expressions(ch, line, child_self, in_test_code, ctx);
            }
            _ => {}
        }

        if ch.is_named() {
            walk_for_omissions(ch, child_self, child_test, line_offset, ctx);
        }
    }
}

fn is_attr_bearing_item(kind: &str) -> bool {
    matches!(
        kind,
        "function_item"
            | "mod_item"
            | "impl_item"
            | "struct_item"
            | "enum_item"
            | "trait_item"
            | "const_item"
            | "static_item"
            | "type_item"
    )
}

fn check_struct_expression(
    node: &SymbolNode<'_>,
    line: usize,
    self_type: Option<&str>,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    let Some(name_node) = node.field("name") else {
        return;
    };
    let raw_name = name_node.text().to_string();
    let Some(body) = node.field("body") else {
        return;
    };
    let (present_fields, has_base_update) = extract_field_initializer_list(&body);
    let byte_pos = node.range().start;

    let resolved_name = resolve_struct_type_alias(&raw_name, self_type, byte_pos, ctx.pf);
    let leaf = resolved_name.rsplit("::").next().unwrap_or(&resolved_name);

    // 1. Check against modified StructDeltas (including Enum::Variant struct variants).
    let mut matched_delta = false;
    let imported_crate =
        resolve_imported_crate_for_name(&raw_name, byte_pos, ctx.pf, ctx.cinfo, ctx.layout);
    let candidates = ctx
        .struct_by_name
        .get(resolved_name.as_str())
        .or_else(|| ctx.struct_by_name.get(leaf));
    if let Some(deltas) = candidates {
        let filtered: Vec<&StructDelta> = deltas
            .iter()
            .copied()
            .filter(|d| {
                if let Some((owner, _)) = d.name.split_once("::") {
                    if resolved_name.contains("::") && !resolved_name.ends_with(&d.name) {
                        return false;
                    }
                    if !resolved_name.contains("::")
                        && !ctx
                            .pf
                            .uses
                            .iter()
                            .any(|u| u.is_glob && u.full_path.contains(owner))
                    {
                        return false;
                    }
                }
                imported_crate
                    .as_deref()
                    .is_none_or(|ic| crate_reaches(ctx.layout, &d.crate_name, ic))
            })
            .collect();
        let unique_origin = verified_delta_origin(
            imported_crate.as_deref(),
            filtered
                .iter()
                .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
        );
        for d in filtered {
            matched_delta = true;
            if !has_base_update && !d.added_fields.is_empty() {
                let missing: Vec<&str> = d
                    .added_fields
                    .iter()
                    .filter(|f| !present_fields.contains(f.as_str()))
                    .map(String::as_str)
                    .collect();
                if !missing.is_empty() {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_struct_init".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0063 candidate: struct `{}` literal missing added field(s): {}",
                            d.name,
                            missing.join(", ")
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                        origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                    });
                }
            }
            if !d.removed_fields.is_empty() {
                let stale: Vec<&str> = d
                    .removed_fields
                    .iter()
                    .filter(|f| present_fields.contains(f.as_str()))
                    .map(String::as_str)
                    .collect();
                if !stale.is_empty() {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_struct_init".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0560 candidate: struct `{}` literal uses removed field(s): {}",
                            d.name,
                            stale.join(", ")
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                        origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                    });
                }
            }
        }
    }

    // 2. Fix #4: Cross-crate/cross-file unmodified struct literal check on edited new lines.
    if !matched_delta
        && ctx.check_cross_crate_lits
        && !has_base_update
        && ctx
            .new_changed_lines
            .is_some_and(|lines| lines.contains(&line))
    {
        if let Some(sinfo) = resolve_struct_definition(
            ctx.path,
            ctx.cinfo,
            &raw_name,
            self_type,
            byte_pos,
            ctx.pf,
            ctx.layout,
            ctx.head_module_sources,
            ctx.parsed_cache,
        ) {
            if !sinfo.fields.is_empty() && !sinfo.non_exhaustive {
                let missing: Vec<&str> = sinfo
                    .fields
                    .iter()
                    .filter(|f| !present_fields.contains(f.as_str()))
                    .map(String::as_str)
                    .collect();
                if !missing.is_empty() {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_struct_init".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0063 candidate: struct `{}` literal missing required field(s): {}",
                            sinfo.name,
                            missing.join(", ")
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: None,
                        origin_crate_name: None,
                    });
                }
            }
        }
    }
}

/// Re-parse value-macro token trees (e.g. `vec![RemoteStruct { ... }]`,
/// `assert_eq!(RemoteStruct { ... }, ...)`) to catch `struct_expression` omissions
/// inside macro arguments that tree-sitter leaves as opaque `token_tree` nodes.
fn check_macro_struct_expressions(
    node: &SymbolNode<'_>,
    macro_line: usize,
    self_type: Option<&str>,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    let macro_name = node
        .field("macro")
        .map(|m| m.text().to_string())
        .unwrap_or_default();
    let macro_leaf = macro_name.rsplit("::").next().unwrap_or(&macro_name);
    if NON_EXPR_MACROS.contains(&macro_leaf) {
        return;
    }
    let Some(tt) = node.children().find(|c| c.kind().as_ref() == "token_tree") else {
        return;
    };
    let raw_tt = tt.text();
    if !raw_tt.contains('{') {
        return;
    }
    // Strip surrounding delimiters `(...)`, `[...]`, or `{...}`.
    let inner = raw_tt
        .strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .or_else(|| raw_tt.strip_prefix('[').and_then(|s| s.strip_suffix(']')))
        .or_else(|| raw_tt.strip_prefix('{').and_then(|s| s.strip_suffix('}')))
        .unwrap_or(&raw_tt);
    // Wrap in a synthetic tuple expression inside a function so comma-separated
    // macro args like `assert_eq!(Foo { a: 1 }, Foo { a: 2 })` parse cleanly.
    let synthetic = format!("fn _m() {{ (\n{inner}\n); }}");
    let sub_ast = parse(&synthetic, SupportLang::Rust);
    let base_line = macro_line.saturating_sub(2);
    for sub in sub_ast.root().dfs() {
        if sub.kind().as_ref() == "struct_expression" {
            // Adjust synthetic line offset back to the real file line.
            let real_line = base_line + sub.start_pos().line();
            let line = real_line.max(macro_line);
            check_struct_expression_from_macro(
                &sub,
                line,
                node.range().start,
                self_type,
                in_test_code,
                ctx,
            );
        }
    }
}

fn check_struct_expression_from_macro(
    sub_node: &SymbolNode<'_>,
    line: usize,
    real_byte_pos: usize,
    self_type: Option<&str>,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    let Some(name_node) = sub_node.field("name") else {
        return;
    };
    let raw_name = name_node.text().to_string();
    let leaf_raw = raw_name.rsplit("::").next().unwrap_or(&raw_name);
    // Require UpperCamelCase type name to avoid false positives on macro DSL blocks.
    if !leaf_raw
        .chars()
        .next()
        .is_some_and(|c| c.is_ascii_uppercase())
    {
        return;
    }
    let Some(body) = sub_node.field("body") else {
        return;
    };
    let (present_fields, has_base_update) = extract_field_initializer_list(&body);
    let resolved_name = resolve_struct_type_alias(&raw_name, self_type, real_byte_pos, ctx.pf);
    let leaf = resolved_name.rsplit("::").next().unwrap_or(&resolved_name);

    let mut matched_delta = false;
    let imported_crate =
        resolve_imported_crate_for_name(&raw_name, real_byte_pos, ctx.pf, ctx.cinfo, ctx.layout);
    if let Some(deltas) = ctx
        .struct_by_name
        .get(resolved_name.as_str())
        .or_else(|| ctx.struct_by_name.get(leaf))
    {
        let filtered: Vec<&StructDelta> = deltas
            .iter()
            .copied()
            .filter(|d| {
                imported_crate
                    .as_deref()
                    .is_none_or(|ic| crate_reaches(ctx.layout, &d.crate_name, ic))
            })
            .collect();
        let unique_origin = verified_delta_origin(
            imported_crate.as_deref(),
            filtered
                .iter()
                .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
        );
        for d in filtered {
            matched_delta = true;
            if !has_base_update && !d.added_fields.is_empty() {
                let missing: Vec<&str> = d
                    .added_fields
                    .iter()
                    .filter(|f| !present_fields.contains(f.as_str()))
                    .map(String::as_str)
                    .collect();
                if !missing.is_empty() {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_struct_init".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0063 candidate: struct `{}` literal in macro missing added field(s): {}",
                            d.name,
                            missing.join(", ")
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                        origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                    });
                }
            }
        }
    }

    if !matched_delta
        && ctx.check_cross_crate_lits
        && !has_base_update
        && ctx.new_changed_lines.is_some_and(|lines| {
            lines.contains(&line)
                || lines.contains(&line.saturating_sub(1))
                || lines.contains(&(line + 1))
        })
    {
        if let Some(sinfo) = resolve_struct_definition(
            ctx.path,
            ctx.cinfo,
            &raw_name,
            self_type,
            real_byte_pos,
            ctx.pf,
            ctx.layout,
            ctx.head_module_sources,
            ctx.parsed_cache,
        ) {
            if !sinfo.fields.is_empty() && !sinfo.non_exhaustive {
                let missing: Vec<&str> = sinfo
                    .fields
                    .iter()
                    .filter(|f| !present_fields.contains(f.as_str()))
                    .map(String::as_str)
                    .collect();
                if !missing.is_empty() {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_struct_init".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0063 candidate: struct `{}` literal in macro missing required field(s): {}",
                            sinfo.name,
                            missing.join(", ")
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: None,
                        origin_crate_name: None,
                    });
                }
            }
        }
    }
}

fn check_struct_pattern(
    node: &SymbolNode<'_>,
    line: usize,
    self_type: Option<&str>,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    let Some(type_node) = node.field("type") else {
        return;
    };
    let raw_name = type_node.text().to_string();
    let resolved_name = resolve_struct_type_alias(&raw_name, self_type, node.range().start, ctx.pf);
    let leaf = resolved_name.rsplit("::").next().unwrap_or(&resolved_name);

    let Some(deltas) = ctx
        .struct_by_name
        .get(resolved_name.as_str())
        .or_else(|| ctx.struct_by_name.get(leaf))
    else {
        return;
    };

    let mut fields = BTreeSet::new();
    let mut has_remaining = false;
    for ch in node.children() {
        match ch.kind().as_ref() {
            "field_pattern" => {
                if let Some(fn_node) = ch.field("name") {
                    fields.insert(fn_node.text().to_string());
                } else if let Some(pat) = ch.field("pattern") {
                    if pat.kind().as_ref() == "shorthand_field_identifier"
                        || pat.kind().as_ref() == "identifier"
                    {
                        fields.insert(pat.text().to_string());
                    }
                }
            }
            "remaining_field_pattern" => has_remaining = true,
            _ => {}
        }
    }

    let imported_crate = resolve_imported_crate_for_name(
        &raw_name,
        node.range().start,
        ctx.pf,
        ctx.cinfo,
        ctx.layout,
    );
    let filtered: Vec<&StructDelta> = deltas
        .iter()
        .copied()
        .filter(|d| {
            imported_crate
                .as_deref()
                .is_none_or(|ic| crate_reaches(ctx.layout, &d.crate_name, ic))
        })
        .collect();
    let unique_origin = verified_delta_origin(
        imported_crate.as_deref(),
        filtered
            .iter()
            .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
    );

    for d in filtered {
        if !has_remaining && !d.added_fields.is_empty() {
            let missing: Vec<&str> = d
                .added_fields
                .iter()
                .filter(|f| !fields.contains(f.as_str()))
                .map(String::as_str)
                .collect();
            if !missing.is_empty() {
                ctx.findings.push(Arm0Finding {
                    code: "omission_struct_pattern".to_string(),
                    category: FindingCategory::Compile,
                    path: ctx.path.to_string(),
                    crate_name: ctx.crate_name.to_string(),
                    line,
                    detail: format!(
                        "E0027 candidate: struct `{}` pattern missing added field(s): {}",
                        d.name,
                        missing.join(", ")
                    ),
                    severity: 1.6,
                    in_test_code,
                    is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                    origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                    origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                });
            }
        }
        if !d.removed_fields.is_empty() {
            let stale: Vec<&str> = d
                .removed_fields
                .iter()
                .filter(|f| fields.contains(f.as_str()))
                .map(String::as_str)
                .collect();
            if !stale.is_empty() {
                ctx.findings.push(Arm0Finding {
                    code: "omission_struct_pattern".to_string(),
                    category: FindingCategory::Compile,
                    path: ctx.path.to_string(),
                    crate_name: ctx.crate_name.to_string(),
                    line,
                    detail: format!(
                        "E0026 candidate: struct `{}` pattern references removed field(s): {}",
                        d.name,
                        stale.join(", ")
                    ),
                    severity: 1.6,
                    in_test_code,
                    is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                    origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                    origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                });
            }
        }
    }
}

/// Fix #3: `omission_enum_match` with full lexical-scope alias resolution (including
/// function-scoped `use Enum as Alias;` and grouped `{Enum as Alias, ...}`) and
/// recursive pattern walking through `or_pattern`, tuple, struct, reference, and
/// captured patterns.
fn check_match_expression(
    node: &SymbolNode<'_>,
    line: usize,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    if ctx.enum_by_name.is_empty() {
        return;
    }
    let Some(body) = node.field("body") else {
        return;
    };

    // Build active lexical-scope alias map and glob-imported enum set at `node`'s byte pos.
    let pos = node.range().start;
    let mut alias_to_orig: BTreeMap<&str, &str> = BTreeMap::new();
    let mut glob_enums: BTreeSet<&str> = BTreeSet::new();
    for u in &ctx.pf.uses {
        if pos >= u.scope_start_byte && pos <= u.scope_end_byte {
            if u.is_glob {
                // `use path::EnumName::*;` -> segment before `::*`
                if let Some(prefix) = u.full_path.strip_suffix("::*") {
                    let enum_cand = prefix.rsplit("::").next().unwrap_or(prefix);
                    if ctx.enum_by_name.contains_key(enum_cand) {
                        glob_enums.insert(enum_cand);
                    }
                }
            } else {
                alias_to_orig.insert(u.local_name.as_str(), u.original_leaf.as_str());
            }
        }
    }

    let mut has_unguarded_wildcard = false;
    let mut matched_variants: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();

    for ch in body.children() {
        if ch.kind().as_ref() != "match_arm" {
            continue;
        }
        let Some(pat_node) = ch.field("pattern") else {
            continue;
        };
        let has_guard = pat_node
            .children()
            .any(|c| c.kind().as_ref() == "match_guard")
            || ch.children().any(|c| c.kind().as_ref() == "match_guard");

        if !has_guard && pattern_is_wildcard(&pat_node, &glob_enums, ctx.enum_by_name) {
            has_unguarded_wildcard = true;
        }
        collect_pattern_enum_variants(
            &pat_node,
            &alias_to_orig,
            &glob_enums,
            ctx.enum_by_name,
            &mut matched_variants,
        );
    }

    if has_unguarded_wildcard {
        return;
    }

    for (enum_name, seen_variants) in matched_variants {
        let Some(deltas) = ctx.enum_by_name.get(enum_name) else {
            continue;
        };
        let imported_crate =
            resolve_imported_crate_for_enum(enum_name, pos, ctx.pf, ctx.cinfo, ctx.layout);
        let filtered: Vec<&EnumDelta> = deltas
            .iter()
            .copied()
            .filter(|delta| {
                imported_crate
                    .as_deref()
                    .is_none_or(|ic| crate_reaches(ctx.layout, &delta.crate_name, ic))
            })
            .collect();
        let unique_origin = verified_delta_origin(
            imported_crate.as_deref(),
            filtered
                .iter()
                .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
        );
        for delta in filtered {
            if delta.added_variants.is_empty() {
                continue;
            }
            let old_count = delta
                .all_head_variants
                .len()
                .saturating_sub(delta.added_variants.len());
            let min_seen = 2usize.min(old_count.max(1));
            if seen_variants.len() < min_seen {
                continue;
            }
            let missing: Vec<&str> = delta
                .added_variants
                .iter()
                .filter(|v| !seen_variants.contains(v.as_str()))
                .map(String::as_str)
                .collect();
            if !missing.is_empty() {
                ctx.findings.push(Arm0Finding {
                    code: "omission_enum_match".to_string(),
                    category: FindingCategory::Compile,
                    path: ctx.path.to_string(),
                    crate_name: ctx.crate_name.to_string(),
                    line,
                    detail: format!(
                        "E0004 candidate: match on enum `{}` missing added variant(s): {}",
                        delta.name,
                        missing.join(", ")
                    ),
                    severity: 1.6,
                    in_test_code,
                    is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                    origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                    origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                });
            }
        }
    }
}

fn pattern_is_wildcard(
    node: &SymbolNode<'_>,
    glob_enums: &BTreeSet<&str>,
    enum_by_name: &BTreeMap<&str, Vec<&EnumDelta>>,
) -> bool {
    match node.kind().as_ref() {
        "match_pattern" => {
            for ch in node.children() {
                if ch.is_named() && ch.kind().as_ref() != "match_guard" {
                    return pattern_is_wildcard(&ch, glob_enums, enum_by_name);
                }
            }
            false
        }
        "wildcard_pattern" => true,
        "or_pattern" => node
            .children()
            .filter(|c| c.is_named())
            .any(|c| pattern_is_wildcard(&c, glob_enums, enum_by_name)),
        "mut_pattern" | "ref_pattern" | "reference_pattern" | "parenthesized_pattern" => node
            .children()
            .filter(|c| c.is_named())
            .any(|c| pattern_is_wildcard(&c, glob_enums, enum_by_name)),
        "identifier" => {
            let txt = node.text();
            let name = txt.trim();
            if name == "_" {
                return true;
            }
            // If glob-imported enum has this variant, it's a variant pattern, not a binding.
            for &ge in glob_enums {
                if let Some(ds) = enum_by_name.get(ge) {
                    if ds
                        .iter()
                        .any(|d| d.all_head_variants.iter().any(|v| v == name))
                    {
                        return false;
                    }
                }
            }
            // Lowercase bare identifier is a catch-all binding.
            name.chars()
                .next()
                .is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        }
        _ => false,
    }
}

fn collect_pattern_enum_variants<'a>(
    node: &SymbolNode<'_>,
    alias_to_orig: &BTreeMap<&str, &str>,
    glob_enums: &BTreeSet<&'a str>,
    enum_by_name: &BTreeMap<&'a str, Vec<&'a EnumDelta>>,
    out: &mut BTreeMap<&'a str, BTreeSet<String>>,
) {
    match node.kind().as_ref() {
        "scoped_identifier" | "scoped_type_identifier" => {
            let txt = node.text();
            if let Some((qual, var)) = split_last_scoped(txt.trim()) {
                let resolved_enum = alias_to_orig.get(qual).copied().unwrap_or(qual);
                if let Some((&canonical_key, deltas)) = enum_by_name.get_key_value(resolved_enum) {
                    if deltas
                        .iter()
                        .any(|delta| delta.all_head_variants.iter().any(|v| v == var))
                    {
                        out.entry(canonical_key)
                            .or_default()
                            .insert(var.to_string());
                    }
                }
            }
        }
        "tuple_struct_pattern" | "struct_pattern" => {
            if let Some(t) = node.field("type") {
                collect_pattern_enum_variants(&t, alias_to_orig, glob_enums, enum_by_name, out);
            }
            for ch in node.children() {
                if ch.is_named() {
                    collect_pattern_enum_variants(
                        &ch,
                        alias_to_orig,
                        glob_enums,
                        enum_by_name,
                        out,
                    );
                }
            }
        }
        "identifier" => {
            let txt = node.text();
            let name = txt.trim();
            for &ge in glob_enums {
                if let Some(deltas) = enum_by_name.get(ge) {
                    if deltas
                        .iter()
                        .any(|delta| delta.all_head_variants.iter().any(|v| v == name))
                    {
                        out.entry(ge).or_default().insert(name.to_string());
                    }
                }
            }
        }
        "match_guard" => {}
        _ => {
            for ch in node.children() {
                if ch.is_named() {
                    collect_pattern_enum_variants(
                        &ch,
                        alias_to_orig,
                        glob_enums,
                        enum_by_name,
                        out,
                    );
                }
            }
        }
    }
}

fn check_call_expression(
    node: &SymbolNode<'_>,
    line: usize,
    self_type: Option<&str>,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    let Some(func) = node.field("function") else {
        return;
    };
    let Some(args) = node.field("arguments") else {
        return;
    };
    let arg_count = count_call_args(&args);

    match func.kind().as_ref() {
        "field_expression" => {
            let Some(method_name) = func.field("field").map(|f| f.text().to_string()) else {
                return;
            };
            if let Some(deltas) = ctx.method_deltas.get(method_name.as_str()) {
                let matching: Vec<&FnArityDelta> = deltas
                    .iter()
                    .copied()
                    .filter(|d| arg_count == d.old_arity && arg_count != d.new_arity)
                    .collect();
                for d in matching {
                    let owner = d
                        .owner_type
                        .as_deref()
                        .map(|o| format!("{o}::"))
                        .unwrap_or_default();
                    // Method calls never resolve the receiver type, so keep the omission
                    // as a heuristic Arm-0 candidate with no directional importer provenance.
                    ctx.findings.push(Arm0Finding {
                        code: "omission_call_arity".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0061 candidate: method call `.{method_name}(...)` passes {} arg(s); `{owner}{method_name}` changed {} -> {}",
                            arg_count, d.old_arity, d.new_arity
                        ),
                        severity: 1.0,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: None,
                        origin_crate_name: None,
                    });
                }
            }
        }
        "scoped_identifier" => {
            let txt = func.text();
            if let Some((qual, fname)) = split_last_scoped(txt.trim()) {
                let resolved_qual = if qual == "Self" {
                    self_type.unwrap_or(qual)
                } else {
                    qual
                };
                let imported_crate = resolve_imported_crate_for_name(
                    txt.trim(),
                    node.range().start,
                    ctx.pf,
                    ctx.cinfo,
                    ctx.layout,
                );
                if let Some(deltas) = ctx.free_or_assoc_deltas.get(fname) {
                    let matching: Vec<&FnArityDelta> = deltas
                        .iter()
                        .copied()
                        .filter(|d| {
                            let owner_matches = match d.owner_type.as_deref() {
                                Some(owner) => owner == resolved_qual,
                                None => true,
                            };
                            owner_matches
                                && arg_count == d.old_arity
                                && arg_count != d.new_arity
                                && imported_crate
                                    .as_deref()
                                    .is_none_or(|ic| crate_reaches(ctx.layout, &d.crate_name, ic))
                        })
                        .collect();
                    let unique_origin = verified_delta_origin(
                        imported_crate.as_deref(),
                        matching
                            .iter()
                            .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
                    );
                    for d in matching {
                        let owner = d
                            .owner_type
                            .as_deref()
                            .map(|o| format!("{o}::"))
                            .unwrap_or_default();
                        ctx.findings.push(Arm0Finding {
                            code: "omission_call_arity".to_string(),
                            category: FindingCategory::Compile,
                            path: ctx.path.to_string(),
                            crate_name: ctx.crate_name.to_string(),
                            line,
                            detail: format!(
                                "E0061 candidate: call `{qual}::{fname}(...)` passes {} arg(s); `{owner}{fname}` changed {} -> {}",
                                arg_count, d.old_arity, d.new_arity
                            ),
                            severity: 1.2,
                            in_test_code,
                            is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                            origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                            origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                        });
                    }
                }
            }
        }
        "identifier" => {
            let fname = func.text().to_string();
            let imported_crate = resolve_imported_crate_for_name(
                &fname,
                node.range().start,
                ctx.pf,
                ctx.cinfo,
                ctx.layout,
            );
            if let Some(deltas) = ctx.free_or_assoc_deltas.get(fname.as_str()) {
                let matching: Vec<&FnArityDelta> = deltas
                    .iter()
                    .copied()
                    .filter(|d| {
                        d.owner_type.is_none()
                            && arg_count == d.old_arity
                            && arg_count != d.new_arity
                            && imported_crate
                                .as_deref()
                                .is_none_or(|ic| crate_reaches(ctx.layout, &d.crate_name, ic))
                    })
                    .collect();
                let unique_origin = verified_delta_origin(
                    imported_crate.as_deref(),
                    matching
                        .iter()
                        .map(|d| (d.source_path.as_str(), d.crate_name.as_str())),
                );
                for d in matching {
                    ctx.findings.push(Arm0Finding {
                        code: "omission_call_arity".to_string(),
                        category: FindingCategory::Compile,
                        path: ctx.path.to_string(),
                        crate_name: ctx.crate_name.to_string(),
                        line,
                        detail: format!(
                            "E0061 candidate: call `{fname}(...)` passes {} arg(s); `{fname}` changed {} -> {}",
                            arg_count, d.old_arity, d.new_arity
                        ),
                        severity: 1.2,
                        in_test_code,
                        is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                        origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                        origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
                    });
                }
            }
        }
        _ => {}
    }
}

fn check_removed_scoped_ref(
    node: &SymbolNode<'_>,
    line: usize,
    in_test_code: bool,
    ctx: &mut OmissionCtx<'_>,
) {
    if ctx.removed_by_pair.is_empty() {
        return;
    }
    let txt = node.text();
    let Some((qual, leaf)) = split_last_scoped(txt.trim()) else {
        return;
    };
    let imported_crate =
        resolve_imported_crate_for_name(qual, node.range().start, ctx.pf, ctx.cinfo, ctx.layout);
    if let Some(rems) = ctx.removed_by_pair.get(&(qual, leaf)) {
        let matching: Vec<&RemovedSymbol> = rems
            .iter()
            .copied()
            .filter(|r| {
                imported_crate
                    .as_deref()
                    .is_none_or(|ic| crate_reaches(ctx.layout, &r.crate_name, ic))
            })
            .collect();
        let unique_origin = verified_delta_origin(
            imported_crate.as_deref(),
            matching
                .iter()
                .map(|r| (r.source_path.as_str(), r.crate_name.as_str())),
        );
        for rem in matching {
            let sev = if rem.kind == "enum_variant" { 1.4 } else { 1.3 };
            ctx.findings.push(Arm0Finding {
                code: "removed_symbol_ref".to_string(),
                category: FindingCategory::Compile,
                path: ctx.path.to_string(),
                crate_name: ctx.crate_name.to_string(),
                line,
                detail: format!(
                    "E0599 candidate: reference to removed {} `{qual}::{leaf}`",
                    rem.kind
                ),
                severity: sev,
                in_test_code,
                is_unedited_reverse_importer: ctx.is_unedited_reverse_importer,
                origin_source_path: unique_origin.as_ref().map(|(p, _)| p.clone()),
                origin_crate_name: unique_origin.as_ref().map(|(_, c)| c.clone()),
            });
        }
    }
}

/// Deterministic compile-import and AST-lint checks on an edited `.rs` file at head.
#[allow(clippy::too_many_arguments)]
pub fn scan_edited_file_ledger(
    path: &str,
    head_src: &str,
    base_pf: Option<&ParsedRustFile>,
    head_pf: &ParsedRustFile,
    hunks: &DiffHunks,
    cinfo: Option<&CrateInfo>,
    layout: &WorkspaceLayout,
    head_module_sources: &BTreeMap<String, String>,
    parsed_cache: &mut BTreeMap<String, ParsedRustFile>,
) -> Vec<Arm0Finding> {
    let Some(cinfo) = cinfo else {
        return Vec::new();
    };
    let crate_name = cinfo.name.as_str();
    let in_test_file = is_test_only_path(path);
    let mut findings: Vec<Arm0Finding> = Vec::new();
    let base_use_paths: BTreeSet<&str> = base_pf
        .map(|bp| bp.uses.iter().map(|u| u.full_path.as_str()).collect())
        .unwrap_or_default();

    // --- A. Import & Crate Dependency Checks (E0432 / E0603) ---
    for u in &head_pf.uses {
        if !hunks.new_changed.contains(&u.line) && base_use_paths.contains(u.full_path.as_str()) {
            continue;
        }
        let segs: Vec<&str> = u
            .full_path
            .split("::")
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect();
        if segs.is_empty() {
            continue;
        }
        let root_seg = segs[0];
        let in_test_code = in_test_file || u.in_cfg_test;

        // 1. Crate dependency check (`unresolved_crate_dep`)
        let is_own_crate = root_seg == cinfo.name
            || cinfo.lib_name.as_deref() == Some(root_seg)
            || head_pf.local_mods.contains(root_seg);
        if !STD_CRATES.contains(&root_seg) && !is_own_crate {
            let mut allowed = cinfo.deps.clone();
            if in_test_code {
                allowed.extend(cinfo.dev_deps.iter().cloned());
            }
            if !allowed.contains(root_seg) {
                if !in_test_code && cinfo.dev_deps.contains(root_seg) {
                    findings.push(Arm0Finding {
                        code: "unresolved_crate_dep".to_string(),
                        category: FindingCategory::Compile,
                        path: path.to_string(),
                        crate_name: crate_name.to_string(),
                        line: u.line,
                        detail: format!(
                            "E0432 candidate: `{root_seg}` is only in [dev-dependencies] of `{}` but imported in non-test code",
                            cinfo.raw_name
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                    });
                    continue;
                } else if layout.is_workspace_crate(root_seg) {
                    findings.push(Arm0Finding {
                        code: "unresolved_crate_dep".to_string(),
                        category: FindingCategory::Compile,
                        path: path.to_string(),
                        crate_name: crate_name.to_string(),
                        line: u.line,
                        detail: format!(
                            "E0432 candidate: workspace crate `{root_seg}` is not listed in `{}` Cargo.toml dependencies",
                            cinfo.raw_name
                        ),
                        severity: 1.6,
                        in_test_code,
                        is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                    });
                    continue;
                }
            }
        }

        // 2. Internal & workspace-crate module leaf + visibility check (`unresolved_import_leaf`, Fix #2)
        if !u.is_glob && segs.len() >= 2 {
            let is_internal = root_seg == "crate"
                || root_seg == "super"
                || root_seg == "self"
                || layout.is_workspace_crate(root_seg);
            if is_internal {
                if let Some((target_path, target_crate, remaining)) = resolve_module_file(
                    path,
                    cinfo,
                    &segs,
                    layout,
                    head_module_sources,
                    u.in_inline_mod,
                ) {
                    if remaining.len() == 1 {
                        let leaf = remaining[0];
                        if leaf != "*" && leaf != "self" {
                            let target_src = head_module_sources
                                .get(&target_path)
                                .map(String::as_str)
                                .unwrap_or("");
                            let target_pf = parsed_cache
                                .entry(target_path.clone())
                                .or_insert_with(|| parse_rust_file(target_src));

                            // Fix #2: If the leaf IS explicitly declared in the target module's AST,
                            // verify visibility directly and NEVER let text/glob fallbacks silence E0603.
                            if let Some(vis) = target_pf.declared_items.get(leaf) {
                                if !is_visible_from(
                                    vis,
                                    &target_path,
                                    &target_crate,
                                    path,
                                    crate_name,
                                    u.in_inline_mod,
                                ) {
                                    findings.push(Arm0Finding {
                                        code: "unresolved_import_leaf".to_string(),
                                        category: FindingCategory::Compile,
                                        path: path.to_string(),
                                        crate_name: crate_name.to_string(),
                                        line: u.line,
                                        detail: format!(
                                            "E0603 candidate: `{leaf}` in `{target_path}` is private (`{:?}`) and not visible from `{path}`",
                                            vis
                                        ),
                                        severity: 1.4,
                                        in_test_code,
                                        is_unedited_reverse_importer: false,
                                        origin_source_path: None,
                                        origin_crate_name: None,
                                    });
                                }
                            } else if !target_pf.has_pub_glob_reexport
                                && !has_word_boundary(target_src, leaf)
                            {
                                findings.push(Arm0Finding {
                                    code: "unresolved_import_leaf".to_string(),
                                    category: FindingCategory::Compile,
                                    path: path.to_string(),
                                    crate_name: crate_name.to_string(),
                                    line: u.line,
                                    detail: format!(
                                        "E0432 candidate: `{leaf}` not found in target module `{target_path}`"
                                    ),
                                    severity: 1.4,
                                    in_test_code,
                                    is_unedited_reverse_importer: false,
                                    origin_source_path: None,
                                    origin_crate_name: None,
                                });
                            }
                        }
                    }
                }
            }
        }
    }

    // Parse AST once for AST-level ledger checks.
    let ast = parse(head_src, SupportLang::Rust);
    let root = ast.root();

    // --- B. Bare `return;` in non-`()` function (`return_unit_mismatch`, E0069) ---
    for f in &head_pf.fns {
        let Some(ref ret) = f.return_type else {
            continue;
        };
        let norm_ret = ret.trim().trim_start_matches("->").trim();
        if norm_ret.is_empty() || norm_ret == "()" {
            continue;
        }
        let fn_in_test = in_test_file || f.in_cfg_test || f.is_test_fn;
        for (ln, txt) in &hunks.added_lines {
            if *ln >= f.start_line && *ln <= f.end_line {
                let trimmed = txt.trim();
                if trimmed == "return;" || trimmed.starts_with("return; //") {
                    findings.push(Arm0Finding {
                        code: "return_unit_mismatch".to_string(),
                        category: FindingCategory::Compile,
                        path: path.to_string(),
                        crate_name: crate_name.to_string(),
                        line: *ln,
                        detail: format!(
                            "E0069 candidate: bare `return;` in `{}` returning `{norm_ret}`",
                            f.name
                        ),
                        severity: 1.6,
                        in_test_code: fn_in_test,
                        is_unedited_reverse_importer: false,
                        origin_source_path: None,
                        origin_crate_name: None,
                    });
                }
            }
        }
    }

    // --- C. Same-file free call arity mismatch (`omission_call_arity`, E0061) ---
    let mut local_free_arities: BTreeMap<&str, BTreeSet<usize>> = BTreeMap::new();
    for f in &head_pf.fns {
        if f.owner_type.is_none() && !f.has_self && !is_common_fn_name(&f.name) {
            local_free_arities
                .entry(f.name.as_str())
                .or_default()
                .insert(f.explicit_arity);
        }
    }
    let unique_local_fns: BTreeMap<&str, usize> = local_free_arities
        .into_iter()
        .filter_map(|(k, s)| {
            if s.len() == 1 {
                Some((k, *s.iter().next()?))
            } else {
                None
            }
        })
        .collect();
    if !unique_local_fns.is_empty() {
        for node in root.dfs() {
            if node.kind().as_ref() != "call_expression" {
                continue;
            }
            let ln = node.start_pos().line() + 1;
            if !hunks.new_changed.contains(&ln) {
                continue;
            }
            let Some(func) = node.field("function") else {
                continue;
            };
            if func.kind().as_ref() != "identifier" {
                continue;
            }
            let fname = func.text().to_string();
            let Some(&expected) = unique_local_fns.get(fname.as_str()) else {
                continue;
            };
            let Some(args) = node.field("arguments") else {
                continue;
            };
            let got = count_call_args(&args);
            if got != expected {
                let in_test_code = in_test_file || line_in_test_fn_or_mod(ln, head_pf);
                findings.push(Arm0Finding {
                    code: "omission_call_arity".to_string(),
                    category: FindingCategory::Compile,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: ln,
                    detail: format!(
                        "E0061 candidate: local call `{fname}(...)` passes {got} arg(s), expected {expected}"
                    ),
                    severity: 1.5,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
    }

    // --- D. Lint Checks ---
    // 1. clippy::type_complexity
    for node in root.dfs() {
        let kind = node.kind();
        let ln = node.start_pos().line() + 1;
        if !hunks.new_changed.contains(&ln) {
            continue;
        }
        if matches!(kind.as_ref(), "function_item" | "type_item") {
            let mut max_score = 0usize;
            if kind.as_ref() == "type_item" {
                if let Some(t) = node.field("type") {
                    max_score = type_complexity_score(&t);
                }
            } else {
                if let Some(params) = node.field("parameters") {
                    for p in params.children() {
                        if p.kind().as_ref() == "parameter" {
                            if let Some(t) = p.field("type") {
                                max_score = max_score.max(type_complexity_score(&t));
                            }
                        }
                    }
                }
                if let Some(ret) = node.field("return_type") {
                    max_score = max_score.max(type_complexity_score(&ret));
                }
            }
            if max_score >= 18 {
                let in_test_code = in_test_file || line_in_test_fn_or_mod(ln, head_pf);
                findings.push(Arm0Finding {
                    code: "lint_type_complexity".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: ln,
                    detail: format!(
                        "clippy::type_complexity candidate: nested type score {max_score}"
                    ),
                    severity: 1.1,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
    }

    // 2. clippy::manual_is_multiple_of
    static MOD_ZERO_RE: OnceLock<Regex> = OnceLock::new();
    let mod_re =
        MOD_ZERO_RE.get_or_init(|| Regex::new(r"%\s*[A-Za-z0-9_]+\s*[!=]=\s*0\b").unwrap());
    for (ln, txt) in &hunks.added_lines {
        let trimmed = txt.trim();
        if trimmed.starts_with("//") {
            continue;
        }
        if mod_re.is_match(trimmed) {
            let in_test_code = in_test_file || line_in_test_fn_or_mod(*ln, head_pf);
            findings.push(Arm0Finding {
                code: "lint_manual_is_multiple_of".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail: "clippy::manual_is_multiple_of candidate: `% n == 0` / `!= 0`".to_string(),
                severity: 1.3,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
    }

    // 3. dead_code & clippy::too_many_arguments
    let base_fn_names: BTreeSet<&str> = base_pf
        .map(|bp| bp.fns.iter().map(|f| f.name.as_str()).collect())
        .unwrap_or_default();
    let base_struct_names: BTreeSet<&str> = base_pf
        .map(|bp| bp.structs.iter().map(|s| s.name.as_str()).collect())
        .unwrap_or_default();
    let base_other_names: BTreeSet<&str> = base_pf
        .map(|bp| bp.others.iter().map(|o| o.name.as_str()).collect())
        .unwrap_or_default();

    for f in &head_pf.fns {
        let in_test_code = in_test_file || f.in_cfg_test || f.is_test_fn;
        if !in_test_code
            && hunks.new_changed.contains(&f.start_line)
            && f.explicit_arity > 7
            && !f.allows.contains("clippy::too_many_arguments")
        {
            findings.push(Arm0Finding {
                code: "lint_too_many_arguments".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: f.start_line,
                detail: format!(
                    "clippy::too_many_arguments candidate: fn `{}` has {} arguments (> 7)",
                    f.name, f.explicit_arity
                ),
                severity: 1.4,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
        if !in_test_code
            && f.vis == Visibility::Private
            && !f.is_trait_impl
            && !f.name.starts_with('_')
            && f.name != "main"
            && hunks.new_changed.contains(&f.start_line)
            && !base_fn_names.contains(f.name.as_str())
            && !f.allows.contains("dead_code")
        {
            let count = head_pf
                .ident_counts_non_use
                .get(&f.name)
                .copied()
                .unwrap_or(0);
            if count <= 1 {
                findings.push(Arm0Finding {
                    code: "lint_dead_code".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: f.start_line,
                    detail: format!(
                        "dead_code candidate: new private fn `{}` appears unused",
                        f.name
                    ),
                    severity: 1.2,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
    }

    for s in &head_pf.structs {
        let in_test_code = in_test_file || s.in_cfg_test;
        if in_test_code || s.allows.contains("dead_code") {
            continue;
        }
        if s.vis == Visibility::Private
            && !s.name.starts_with('_')
            && hunks.new_changed.contains(&s.start_line)
            && !base_struct_names.contains(s.name.as_str())
        {
            let count = head_pf
                .ident_counts_non_use
                .get(&s.name)
                .copied()
                .unwrap_or(0);
            if count <= 1 {
                findings.push(Arm0Finding {
                    code: "lint_dead_code".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: s.start_line,
                    detail: format!(
                        "dead_code candidate: new private struct `{}` appears unused",
                        s.name
                    ),
                    severity: 1.2,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
        // Private field dead_code check on newly added structs
        if !base_struct_names.contains(s.name.as_str()) && hunks.new_changed.contains(&s.start_line)
        {
            for fname in &s.fields {
                if fname.starts_with('_') {
                    continue;
                }
                if s.field_vis.get(fname) == Some(&Visibility::Private) {
                    let count = head_pf
                        .ident_counts_non_use
                        .get(fname)
                        .copied()
                        .unwrap_or(0);
                    if count <= 1 {
                        findings.push(Arm0Finding {
                            code: "lint_dead_code".to_string(),
                            category: FindingCategory::Lint,
                            path: path.to_string(),
                            crate_name: crate_name.to_string(),
                            line: s.start_line,
                            detail: format!(
                                "dead_code candidate: new private field `{}.{}` appears unused",
                                s.name, fname
                            ),
                            severity: 1.0,
                            in_test_code,
                            is_unedited_reverse_importer: false,
                            origin_source_path: None,
                            origin_crate_name: None,
                        });
                    }
                }
            }
        }
    }

    for o in &head_pf.others {
        let in_test_code = in_test_file || o.in_cfg_test;
        if in_test_code
            || o.vis != Visibility::Private
            || o.name.starts_with('_')
            || o.allows.contains("dead_code")
            || !matches!(o.kind.as_str(), "const" | "static" | "type")
        {
            continue;
        }
        if hunks.new_changed.contains(&o.start_line) && !base_other_names.contains(o.name.as_str())
        {
            let count = head_pf
                .ident_counts_non_use
                .get(&o.name)
                .copied()
                .unwrap_or(0);
            if count <= 1 {
                findings.push(Arm0Finding {
                    code: "lint_dead_code".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: o.start_line,
                    detail: format!(
                        "dead_code candidate: new private {} `{}` appears unused",
                        o.kind, o.name
                    ),
                    severity: 1.2,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
    }

    // 4. clippy::enum_variant_names
    for e in &head_pf.enums {
        let in_test_code = in_test_file || e.in_cfg_test;
        if in_test_code
            || !hunks.new_changed.contains(&e.start_line)
            || e.variants.len() < 3
            || e.allows.contains("clippy::enum_variant_names")
        {
            continue;
        }
        let words: Vec<Vec<String>> = e.variants.iter().map(|v| camel_words(&v.name)).collect();
        if words.iter().all(|w| w.len() >= 2) {
            let first = &words[0][0];
            let last = words[0].last().unwrap();
            let same_prefix = words.iter().all(|w| &w[0] == first);
            let same_suffix = words.iter().all(|w| w.last().unwrap() == last);
            if same_prefix || same_suffix {
                let shared = if same_prefix { first } else { last };
                findings.push(Arm0Finding {
                    code: "lint_enum_variant_names".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: e.start_line,
                    detail: format!(
                        "clippy::enum_variant_names candidate: all {} variants of `{}` share `{shared}`",
                        e.variants.len(),
                        e.name
                    ),
                    severity: 1.3,
                    in_test_code,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
            }
        }
    }

    // 5. unused_imports
    for u in &head_pf.uses {
        if u.is_glob
            || u.vis.is_non_private()
            || u.local_name == "_"
            || u.local_name == "self"
            || COMMON_STD_TRAITS.contains(&u.local_name.as_str())
            || u.allows.contains("unused_imports")
        {
            continue;
        }
        if !hunks.new_changed.contains(&u.line) {
            continue;
        }
        let count = head_pf
            .ident_counts_non_use
            .get(&u.local_name)
            .copied()
            .unwrap_or(0);
        if count == 0 {
            findings.push(Arm0Finding {
                code: "lint_unused_import".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: u.line,
                detail: format!(
                    "unused_imports candidate: imported `{}` never referenced in file",
                    u.local_name
                ),
                severity: 1.1,
                in_test_code: in_test_file || u.in_cfg_test,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
    }

    // 6. clippy::items_after_test_module
    if let Some(first_test_mod_end) = head_pf.cfg_test_mod_lines.iter().map(|(_, end)| *end).min() {
        for (ln, kind) in &head_pf.non_test_item_lines {
            if *ln > first_test_mod_end && hunks.new_changed.contains(ln) {
                findings.push(Arm0Finding {
                    code: "lint_items_after_test_module".to_string(),
                    category: FindingCategory::Lint,
                    path: path.to_string(),
                    crate_name: crate_name.to_string(),
                    line: *ln,
                    detail: format!(
                        "clippy::items_after_test_module candidate: `{kind}` declared after #[cfg(test)] mod"
                    ),
                    severity: 1.4,
                    in_test_code: in_test_file,
                    is_unedited_reverse_importer: false,
                    origin_source_path: None,
                    origin_crate_name: None,
                });
                break;
            }
        }
    }

    // 7. Syntactic clippy idioms on added lines
    static ERR_EXPECT_RE: OnceLock<Regex> = OnceLock::new();
    static NESTED_FORMAT_RE: OnceLock<Regex> = OnceLock::new();
    static SINGLE_CONCAT_RE: OnceLock<Regex> = OnceLock::new();
    static NEEDLESS_BORROW_RE: OnceLock<Regex> = OnceLock::new();
    static CHUNKS_EXACT_RE: OnceLock<Regex> = OnceLock::new();

    let err_expect = ERR_EXPECT_RE.get_or_init(|| Regex::new(r"\.err\(\)\s*\.expect\(").unwrap());
    let nested_format = NESTED_FORMAT_RE.get_or_init(|| {
        Regex::new(
            r"\b(?:format|println|eprintln|write|writeln|panic|anyhow|bail)!\s*\([^;\n]*format!\(",
        )
        .unwrap()
    });
    let single_concat =
        SINGLE_CONCAT_RE.get_or_init(|| Regex::new(r#"\bconcat!\s*\(\s*"[^"]*"\s*\)"#).unwrap());
    let needless_borrow = NEEDLESS_BORROW_RE.get_or_init(|| {
        Regex::new(r#"\.(?:arg|args|current_dir|env|join|starts_with|ends_with|contains|strip_prefix|strip_suffix)\(\s*&(?:"|\[|vec!|format!)"#).unwrap()
    });
    let chunks_exact =
        CHUNKS_EXACT_RE.get_or_init(|| Regex::new(r"\.chunks_exact\(\s*\d+\s*\)").unwrap());

    for (ln, txt) in &hunks.added_lines {
        let stripped = txt.trim();
        if stripped.starts_with("//") {
            continue;
        }
        let in_test_code = in_test_file || line_in_test_fn_or_mod(*ln, head_pf);
        if err_expect.is_match(stripped) {
            findings.push(Arm0Finding {
                code: "lint_clippy_idiom".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail: "clippy::err_expect candidate: `.err().expect(...)` -> `.expect_err(...)`"
                    .to_string(),
                severity: 1.3,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
        if nested_format.is_match(stripped) {
            findings.push(Arm0Finding {
                code: "lint_clippy_idiom".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail:
                    "clippy::format_in_format_args candidate: nested `format!()` inside format macro"
                        .to_string(),
                severity: 1.2,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
        if single_concat.is_match(stripped) {
            findings.push(Arm0Finding {
                code: "lint_clippy_idiom".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail: "clippy::useless_concat candidate: single-argument `concat!(...)`"
                    .to_string(),
                severity: 1.2,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
        if needless_borrow.is_match(stripped) {
            findings.push(Arm0Finding {
                code: "lint_needless_borrow".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail:
                    "clippy::needless_borrows_for_generic_args candidate: borrowed literal/slice in generic arg"
                        .to_string(),
                severity: 1.0,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
        if chunks_exact.is_match(stripped) {
            findings.push(Arm0Finding {
                code: "lint_clippy_idiom".to_string(),
                category: FindingCategory::Lint,
                path: path.to_string(),
                crate_name: crate_name.to_string(),
                line: *ln,
                detail:
                    "clippy::chunks_exact_to_as_chunks candidate: constant-size `.chunks_exact(N)`"
                        .to_string(),
                severity: 1.0,
                in_test_code,
                is_unedited_reverse_importer: false,
                origin_source_path: None,
                origin_crate_name: None,
            });
        }
    }

    dedup_findings(findings)
}

fn crate_reaches(layout: &WorkspaceLayout, source_crate: &str, target_crate: &str) -> bool {
    if source_crate == target_crate {
        return true;
    }
    layout
        .transitive_reverse_deps
        .get(source_crate)
        .is_some_and(|set| set.contains(target_crate))
}

/// If all matching candidate deltas agree on one `(source_path, crate_name)` origin,
/// return that resolved origin; otherwise return `None` so ambiguous/unproven
/// findings never populate source-qualified reverse-importer maps.
fn verified_delta_origin<'a>(
    imported_crate: Option<&str>,
    origins: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<(String, String)> {
    let ic = imported_crate?;
    unique_delta_origin(origins.into_iter().filter(|(_, c)| *c == ic))
}

fn unique_delta_origin<'a>(
    origins: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Option<(String, String)> {
    let mut unique: BTreeSet<(&str, &str)> = BTreeSet::new();
    for pair in origins {
        unique.insert(pair);
    }
    if unique.len() == 1 {
        let (p, c) = unique.into_iter().next()?;
        Some((p.to_string(), c.to_string()))
    } else {
        None
    }
}

/// Resolve the workspace crate a name (scoped path or imported identifier) refers to
/// at `byte_pos`, if unambiguously named by syntax or lexical-scope `use` imports.
fn resolve_imported_crate_for_name(
    raw_name: &str,
    byte_pos: usize,
    pf: &ParsedRustFile,
    cinfo: Option<&CrateInfo>,
    layout: &WorkspaceLayout,
) -> Option<String> {
    let trimmed = raw_name.trim();
    if let Some((first_seg, _)) = trimmed.split_once("::") {
        let first = first_seg.trim();
        if matches!(first, "crate" | "super" | "self") {
            return cinfo.map(|c| c.name.clone());
        }
        if let Some(ci) = layout.crate_by_import_name(first) {
            return Some(ci.name.clone());
        }
        // Qualified under an imported type/module name (e.g. `Alias::method`): resolve `first`.
        return resolve_imported_crate_for_ident(first, byte_pos, pf, cinfo, layout);
    }
    resolve_imported_crate_for_ident(trimmed, byte_pos, pf, cinfo, layout)
}

fn resolve_imported_crate_for_ident(
    ident: &str,
    byte_pos: usize,
    pf: &ParsedRustFile,
    cinfo: Option<&CrateInfo>,
    layout: &WorkspaceLayout,
) -> Option<String> {
    let mut found: BTreeSet<String> = BTreeSet::new();
    for u in &pf.uses {
        if !u.is_glob
            && u.local_name == ident
            && byte_pos >= u.scope_start_byte
            && byte_pos <= u.scope_end_byte
        {
            if let Some(root_seg) = u.full_path.split("::").next() {
                if matches!(root_seg, "crate" | "super" | "self") {
                    if let Some(ci) = cinfo {
                        found.insert(ci.name.clone());
                    }
                } else if let Some(ci) = layout.crate_by_import_name(root_seg) {
                    found.insert(ci.name.clone());
                }
            }
        }
    }
    if found.len() == 1 {
        found.into_iter().next()
    } else {
        None
    }
}

fn resolve_imported_crate_for_enum(
    enum_name: &str,
    byte_pos: usize,
    pf: &ParsedRustFile,
    cinfo: Option<&CrateInfo>,
    layout: &WorkspaceLayout,
) -> Option<String> {
    let mut found: BTreeSet<String> = BTreeSet::new();
    for u in &pf.uses {
        if byte_pos < u.scope_start_byte || byte_pos > u.scope_end_byte {
            continue;
        }
        let matches_enum = if u.is_glob {
            u.full_path
                .strip_suffix("::*")
                .and_then(|p| p.rsplit("::").next())
                == Some(enum_name)
        } else {
            u.original_leaf == enum_name || u.local_name == enum_name
        };
        if matches_enum {
            if let Some(root_seg) = u.full_path.split("::").next() {
                if matches!(root_seg, "crate" | "super" | "self") {
                    if let Some(ci) = cinfo {
                        found.insert(ci.name.clone());
                    }
                } else if let Some(ci) = layout.crate_by_import_name(root_seg) {
                    found.insert(ci.name.clone());
                }
            }
        }
    }
    if found.len() == 1 {
        found.into_iter().next()
    } else {
        None
    }
}

fn extract_field_initializer_list(body: &SymbolNode<'_>) -> (BTreeSet<String>, bool) {
    let mut fields = BTreeSet::new();
    let mut has_base = false;
    for ch in body.children() {
        match ch.kind().as_ref() {
            "field_initializer" => {
                if let Some(f) = ch.field("field") {
                    fields.insert(f.text().to_string());
                }
            }
            "shorthand_field_initializer" => {
                let txt = ch.text();
                let name = txt.trim();
                if !name.is_empty() {
                    fields.insert(name.to_string());
                }
            }
            "base_field_initializer" => {
                has_base = true;
            }
            _ => {}
        }
    }
    (fields, has_base)
}

fn resolve_struct_type_alias(
    raw_name: &str,
    self_type: Option<&str>,
    byte_pos: usize,
    pf: &ParsedRustFile,
) -> String {
    let trimmed = raw_name.trim();
    if trimmed == "Self" {
        if let Some(st) = self_type {
            return st.to_string();
        }
    }
    if !trimmed.contains("::") {
        for u in &pf.uses {
            if !u.is_glob
                && u.local_name == trimmed
                && byte_pos >= u.scope_start_byte
                && byte_pos <= u.scope_end_byte
            {
                return u.original_leaf.clone();
            }
        }
    }
    trimmed.to_string()
}

/// Resolve an unmodified struct literal's type to its head `StructInfo` across
/// the same file, same crate, or another workspace crate.
#[allow(clippy::too_many_arguments)]
fn resolve_struct_definition(
    importer_path: &str,
    cinfo: Option<&CrateInfo>,
    raw_name: &str,
    self_type: Option<&str>,
    byte_pos: usize,
    pf: &ParsedRustFile,
    layout: &WorkspaceLayout,
    head_module_sources: &BTreeMap<String, String>,
    parsed_cache: &mut BTreeMap<String, ParsedRustFile>,
) -> Option<StructInfo> {
    let trimmed = raw_name.trim();
    let lookup_name = if trimmed == "Self" {
        self_type?
    } else {
        trimmed
    };

    // 1. Same file definition
    if !lookup_name.contains("::") {
        if let Some(local) = pf.structs.iter().find(|s| s.name == lookup_name) {
            return Some(local.clone());
        }
    }

    let cinfo = cinfo?;

    // 2. Build the full path segments either from `lookup_name` directly (if scoped)
    // or by matching an active `use` import.
    let mut candidate_paths: Vec<(&UseInfo, Vec<String>)> = Vec::new();
    let direct_segs: Option<Vec<String>> = if lookup_name.contains("::") {
        let segs: Vec<String> = lookup_name
            .split("::")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .collect();
        if !segs.is_empty() {
            Some(segs)
        } else {
            None
        }
    } else {
        for u in &pf.uses {
            if !u.is_glob
                && u.local_name == lookup_name
                && byte_pos >= u.scope_start_byte
                && byte_pos <= u.scope_end_byte
            {
                let segs: Vec<String> = u
                    .full_path
                    .split("::")
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect();
                if segs.len() >= 2 {
                    candidate_paths.push((u, segs));
                }
            }
        }
        None
    };

    if let Some(segs) = direct_segs {
        let seg_refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        if let Some((target_path, _target_crate, rem)) = resolve_module_file(
            importer_path,
            cinfo,
            &seg_refs,
            layout,
            head_module_sources,
            false,
        ) {
            if rem.len() == 1 {
                return find_struct_in_module(
                    &target_path,
                    rem[0],
                    layout,
                    head_module_sources,
                    parsed_cache,
                    0,
                );
            }
        }
    }

    for (u, segs) in candidate_paths {
        let seg_refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        if let Some((target_path, _target_crate, rem)) = resolve_module_file(
            importer_path,
            cinfo,
            &seg_refs,
            layout,
            head_module_sources,
            u.in_inline_mod,
        ) {
            if rem.len() == 1 {
                if let Some(s) = find_struct_in_module(
                    &target_path,
                    rem[0],
                    layout,
                    head_module_sources,
                    parsed_cache,
                    0,
                ) {
                    return Some(s);
                }
            }
        }
    }

    None
}

fn find_struct_in_module(
    module_path: &str,
    struct_name: &str,
    layout: &WorkspaceLayout,
    head_module_sources: &BTreeMap<String, String>,
    parsed_cache: &mut BTreeMap<String, ParsedRustFile>,
    depth: usize,
) -> Option<StructInfo> {
    if depth > 3 {
        return None;
    }
    let src = head_module_sources.get(module_path)?;
    if !parsed_cache.contains_key(module_path) {
        parsed_cache.insert(module_path.to_string(), parse_rust_file(src));
    }
    let pf = parsed_cache.get(module_path)?;
    if let Some(s) = pf.structs.iter().find(|s| s.name == struct_name) {
        return Some(s.clone());
    }
    // Follow one hop of `pub use` re-exports in the target module (e.g. `crate_b` re-exporting from `crate_a`).
    let reexports: Vec<(Vec<String>, bool)> = pf
        .uses
        .iter()
        .filter(|u| u.vis.is_non_private() && !u.is_glob && u.local_name == struct_name)
        .map(|u| {
            (
                u.full_path
                    .split("::")
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
                    .collect(),
                u.in_inline_mod,
            )
        })
        .collect();
    let mod_crate = layout.crate_for_path(module_path)?;
    for (segs, in_inline) in reexports {
        let seg_refs: Vec<&str> = segs.iter().map(String::as_str).collect();
        if let Some((next_path, _, rem)) = resolve_module_file(
            module_path,
            mod_crate,
            &seg_refs,
            layout,
            head_module_sources,
            in_inline,
        ) {
            if rem.len() == 1 {
                if let Some(s) = find_struct_in_module(
                    &next_path,
                    rem[0],
                    layout,
                    head_module_sources,
                    parsed_cache,
                    depth + 1,
                ) {
                    return Some(s);
                }
            }
        }
    }
    None
}

/// Resolve a Rust `use` path (`crate::...`, `super::...`, `self::...`, or `<ws_crate>::...`)
/// against `head_module_sources`, returning `(target_file_path, target_crate_name, remaining_segments)`.
pub fn resolve_module_file<'a>(
    importer_path: &str,
    importer_crate: &CrateInfo,
    segs: &[&'a str],
    layout: &WorkspaceLayout,
    head_module_sources: &BTreeMap<String, String>,
    in_inline_mod: bool,
) -> Option<(String, String, Vec<&'a str>)> {
    if segs.is_empty() {
        return None;
    }

    let (target_crate, mut cur_dir, mut cur_file, mut idx) = match segs[0] {
        "crate" => {
            let src_dir = WorkspaceLayout::crate_src_dir(importer_crate);
            let root_file = pick_crate_root_file(&src_dir, head_module_sources)?;
            (importer_crate.name.clone(), src_dir, root_file, 1usize)
        }
        "self" => {
            let dir = module_dir_for_file(importer_path);
            (
                importer_crate.name.clone(),
                dir,
                importer_path.to_string(),
                1usize,
            )
        }
        "super" => {
            let mut dir = module_dir_for_file(importer_path);
            let mut file = importer_path.to_string();
            let mut idx = 0usize;
            if in_inline_mod {
                // One leading `super::` inside an inline `mod tests { ... }` climbs to the enclosing file itself.
                idx += 1;
            }
            while idx < segs.len() && segs[idx] == "super" {
                let (parent_dir, parent_file) = parent_module(&file, &dir, head_module_sources)?;
                dir = parent_dir;
                file = parent_file;
                idx += 1;
            }
            (importer_crate.name.clone(), dir, file, idx)
        }
        other => {
            let target = layout.crate_by_import_name(other)?;
            let src_dir = WorkspaceLayout::crate_src_dir(target);
            let root_file = pick_crate_root_file(&src_dir, head_module_sources)?;
            (target.name.clone(), src_dir, root_file, 1usize)
        }
    };

    // Walk submodule segments as deeply as files exist in `head_module_sources`.
    while idx < segs.len() {
        let seg = segs[idx];
        if seg == "*" || seg == "self" {
            break;
        }
        let cand_file = format!("{cur_dir}/{seg}.rs");
        let cand_mod = format!("{cur_dir}/{seg}/mod.rs");
        if head_module_sources.contains_key(&cand_file) {
            cur_file = cand_file;
            cur_dir = format!("{cur_dir}/{seg}");
            idx += 1;
        } else if head_module_sources.contains_key(&cand_mod) {
            cur_file = cand_mod;
            cur_dir = format!("{cur_dir}/{seg}");
            idx += 1;
        } else {
            break;
        }
    }

    Some((cur_file, target_crate, segs[idx..].to_vec()))
}

fn pick_crate_root_file(
    src_dir: &str,
    head_module_sources: &BTreeMap<String, String>,
) -> Option<String> {
    let lib = format!("{src_dir}/lib.rs");
    if head_module_sources.contains_key(&lib) {
        return Some(lib);
    }
    let main = format!("{src_dir}/main.rs");
    if head_module_sources.contains_key(&main) {
        return Some(main);
    }
    None
}

fn module_dir_for_file(file_path: &str) -> String {
    if let Some((dir, fname)) = file_path.rsplit_once('/') {
        if matches!(fname, "lib.rs" | "main.rs" | "mod.rs") {
            dir.to_string()
        } else {
            let stem = fname.strip_suffix(".rs").unwrap_or(fname);
            format!("{dir}/{stem}")
        }
    } else {
        String::new()
    }
}

fn parent_module(
    file_path: &str,
    _cur_dir: &str,
    head_module_sources: &BTreeMap<String, String>,
) -> Option<(String, String)> {
    let (dir, fname) = file_path.rsplit_once('/')?;
    let parent_dir = if matches!(fname, "mod.rs") {
        dir.rsplit_once('/').map(|(p, _)| p).unwrap_or("")
    } else if matches!(fname, "lib.rs" | "main.rs") {
        return None;
    } else {
        dir
    };
    if parent_dir.is_empty() {
        return None;
    }
    for cand in [
        format!("{parent_dir}/mod.rs"),
        format!("{parent_dir}/lib.rs"),
        format!("{parent_dir}/main.rs"),
        format!("{parent_dir}.rs"),
    ] {
        if head_module_sources.contains_key(&cand) {
            return Some((parent_dir.to_string(), cand));
        }
    }
    None
}

/// Rust visibility check between a declared item in `(target_path, target_crate)` and
/// an importer at `(importer_path, importer_crate)`.
fn is_visible_from(
    vis: &Visibility,
    target_path: &str,
    target_crate: &str,
    importer_path: &str,
    importer_crate: &str,
    importer_in_inline_mod: bool,
) -> bool {
    match vis {
        Visibility::Public => true,
        Visibility::PubCrate => target_crate == importer_crate,
        Visibility::PubSuper => {
            if target_crate != importer_crate {
                return false;
            }
            if target_path == importer_path {
                return true;
            }
            // Visible to parent module, sibling modules under the same parent dir, and descendants.
            let target_parent = module_parent_dir(target_path);
            let importer_parent = module_parent_dir(importer_path);
            target_parent == importer_parent
                || is_ancestor_module(target_path, importer_path)
                || importer_path.starts_with(&format!("{target_parent}/"))
        }
        Visibility::PubIn(_) => target_crate == importer_crate,
        Visibility::Private => {
            if target_crate != importer_crate {
                return false;
            }
            // In Rust, child modules (inline or out-of-line) can see private items of ancestor modules.
            if target_path == importer_path && importer_in_inline_mod {
                return true;
            }
            is_ancestor_module(target_path, importer_path)
        }
    }
}

fn module_parent_dir(path: &str) -> &str {
    let Some((dir, fname)) = path.rsplit_once('/') else {
        return "";
    };
    if fname == "mod.rs" {
        dir.rsplit_once('/').map(|(p, _)| p).unwrap_or(dir)
    } else {
        dir
    }
}

fn is_ancestor_module(ancestor_path: &str, descendant_path: &str) -> bool {
    if ancestor_path == descendant_path {
        return false;
    }
    let ancestor_dir = module_dir_for_file(ancestor_path);
    !ancestor_dir.is_empty() && descendant_path.starts_with(&format!("{ancestor_dir}/"))
}

fn count_call_args(args_node: &SymbolNode<'_>) -> usize {
    args_node
        .children()
        .filter(|c| c.is_named() && !matches!(c.kind().as_ref(), "line_comment" | "block_comment"))
        .count()
}

fn split_last_scoped(text: &str) -> Option<(&str, &str)> {
    let (prefix, leaf) = text.rsplit_once("::")?;
    let qual = prefix.rsplit("::").next().unwrap_or(prefix).trim();
    let leaf = leaf.trim();
    if qual.is_empty() || leaf.is_empty() {
        None
    } else {
        Some((qual, leaf))
    }
}

fn type_complexity_score(node: &SymbolNode<'_>) -> usize {
    match node.kind().as_ref() {
        "generic_type" | "tuple_type" | "function_type" | "abstract_type" | "dynamic_type" => {
            let mut child_max = 0usize;
            let mut child_sum = 0usize;
            for ch in node.children() {
                if ch.is_named() {
                    let s = type_complexity_score(&ch);
                    child_max = child_max.max(s);
                    child_sum += s;
                }
            }
            1 + child_max * 2 + (child_sum / 2)
        }
        "reference_type" | "pointer_type" | "array_type" | "type_arguments" => node
            .children()
            .filter(|c| c.is_named())
            .map(|c| type_complexity_score(&c))
            .sum(),
        _ => 0,
    }
}

fn camel_words(name: &str) -> Vec<String> {
    static RE: OnceLock<Regex> = OnceLock::new();
    let re = RE.get_or_init(|| Regex::new(r"[A-Z][a-z0-9]*").unwrap());
    re.find_iter(name).map(|m| m.as_str().to_string()).collect()
}

fn line_in_test_fn_or_mod(line: usize, pf: &ParsedRustFile) -> bool {
    if pf
        .cfg_test_mod_lines
        .iter()
        .any(|(s, e)| line >= *s && line <= *e)
    {
        return true;
    }
    pf.fns
        .iter()
        .any(|f| (f.in_cfg_test || f.is_test_fn) && line >= f.start_line && line <= f.end_line)
}

fn has_word_boundary(haystack: &str, needle: &str) -> bool {
    if needle.is_empty() {
        return false;
    }
    let bytes = haystack.as_bytes();
    let mut start = 0;
    while let Some(pos) = haystack[start..].find(needle) {
        let abs = start + pos;
        let before_ok =
            abs == 0 || !(bytes[abs - 1].is_ascii_alphanumeric() || bytes[abs - 1] == b'_');
        let end = abs + needle.len();
        let after_ok =
            end == bytes.len() || !(bytes[end].is_ascii_alphanumeric() || bytes[end] == b'_');
        if before_ok && after_ok {
            return true;
        }
        start = abs + needle.len();
    }
    false
}

fn dedup_findings(findings: Vec<Arm0Finding>) -> Vec<Arm0Finding> {
    let mut seen: BTreeSet<(String, usize, String)> = BTreeSet::new();
    let mut out = Vec::with_capacity(findings.len());
    for f in findings {
        let prefix: String = f.detail.chars().take(60).collect();
        if seen.insert((f.code.clone(), f.line, prefix)) {
            out.push(f);
        }
    }
    out
}
