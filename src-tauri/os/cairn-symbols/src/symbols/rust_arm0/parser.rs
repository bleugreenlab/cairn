//! Tree-sitter-rust CST parser for Arm-0 symbolic analysis.
//!
//! Uses `cairn-symbols`'s bundled `ast-grep` Rust grammar (`SupportLang::Rust`)
//! to extract structs, enums, functions, other items, lexical-scoped `use`
//! declarations (including aliases and globs), visibility, `#[cfg(test)]`
//! inheritance, leaf enclosing spans, and non-`use` identifier frequencies.

use std::collections::{BTreeMap, BTreeSet};

use ast_grep_language::SupportLang;

use crate::symbols::engine::{parse, SymbolNode};

/// Rust item visibility extracted from a `visibility_modifier` CST node.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Visibility {
    Public,
    PubCrate,
    PubSuper,
    PubIn(String),
    Private,
}

impl Visibility {
    pub fn is_public(&self) -> bool {
        matches!(self, Self::Public)
    }

    pub fn is_non_private(&self) -> bool {
        !matches!(self, Self::Private)
    }

    /// Numeric rank for picking the widest visibility when an item is both
    /// declared and re-exported in the same module.
    fn rank(&self) -> u8 {
        match self {
            Self::Private => 0,
            Self::PubSuper => 1,
            Self::PubIn(_) => 2,
            Self::PubCrate => 3,
            Self::Public => 4,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct AttrFlags {
    pub is_cfg_test: bool,
    pub is_test_fn: bool,
    pub non_exhaustive: bool,
    pub macro_export: bool,
    pub allows: BTreeSet<String>,
}

#[derive(Debug, Clone)]
pub struct StructInfo {
    pub name: String,
    pub fields: Vec<String>,
    pub field_vis: BTreeMap<String, Visibility>,
    pub tuple_arity: Option<usize>,
    pub is_unit: bool,
    pub vis: Visibility,
    pub non_exhaustive: bool,
    pub in_cfg_test: bool,
    pub allows: BTreeSet<String>,
    pub start_line: usize,
    pub end_line: usize,
}

#[derive(Debug, Clone)]
pub struct EnumVariantInfo {
    pub name: String,
    pub fields: Vec<String>,
    pub tuple_arity: Option<usize>,
}

#[derive(Debug, Clone)]
pub struct EnumInfo {
    pub name: String,
    pub variants: Vec<EnumVariantInfo>,
    pub vis: Visibility,
    pub non_exhaustive: bool,
    pub in_cfg_test: bool,
    pub allows: BTreeSet<String>,
    pub start_line: usize,
    pub end_line: usize,
}

#[derive(Debug, Clone)]
pub struct FnInfo {
    pub name: String,
    pub owner_type: Option<String>,
    pub is_trait_impl: bool,
    pub has_self: bool,
    pub explicit_arity: usize,
    pub return_type: Option<String>,
    pub header_line: String,
    pub vis: Visibility,
    pub in_cfg_test: bool,
    pub is_test_fn: bool,
    pub allows: BTreeSet<String>,
    pub start_line: usize,
    pub end_line: usize,
    pub start_byte: usize,
    pub end_byte: usize,
}

#[derive(Debug, Clone)]
pub struct OtherItemInfo {
    pub kind: String,
    pub name: String,
    pub vis: Visibility,
    pub in_cfg_test: bool,
    pub allows: BTreeSet<String>,
    pub start_line: usize,
    pub end_line: usize,
}

#[derive(Debug, Clone)]
pub struct UseInfo {
    /// Full normalized path (e.g. `crate::foo::Bar`, `super::EventKind`, `crate::foo::*`).
    pub full_path: String,
    /// Local binding name introduced in scope (`Bar`, `Alias`, or `*`).
    pub local_name: String,
    /// Unaliased trailing segment (`Bar`, or `*` for glob).
    pub original_leaf: String,
    /// Explicit alias when written `use path::Orig as Alias;`.
    pub alias: Option<String>,
    pub is_glob: bool,
    pub vis: Visibility,
    pub in_cfg_test: bool,
    pub allows: BTreeSet<String>,
    pub line: usize,
    /// Byte span of the lexical scope (`declaration_list`, `block`, or whole file)
    /// in which this `use` declaration is active.
    pub scope_start_byte: usize,
    pub scope_end_byte: usize,
    /// True when declared inside an inline `mod foo { ... }` block.
    pub in_inline_mod: bool,
}

#[derive(Debug, Clone)]
pub struct LeafSpan {
    pub start_byte: usize,
    pub end_byte: usize,
    pub start_line: usize,
    pub end_line: usize,
    pub enclosing_header: String,
}

#[derive(Debug, Clone, Default)]
pub struct ParsedRustFile {
    pub structs: Vec<StructInfo>,
    pub enums: Vec<EnumInfo>,
    pub fns: Vec<FnInfo>,
    pub others: Vec<OtherItemInfo>,
    pub uses: Vec<UseInfo>,
    pub leaf_spans: Vec<LeafSpan>,
    /// Top-level items and non-private `use` re-exports -> widest declared visibility.
    pub declared_items: BTreeMap<String, Visibility>,
    /// Top-level `mod <name>` declarations (inline or bodyless).
    pub local_mods: BTreeSet<String>,
    /// True when the module contains a top-level `pub`/`pub(crate)` glob re-export.
    pub has_pub_glob_reexport: bool,
    /// `(start_line, end_line)` for top-level `#[cfg(test)] mod ... { ... }` blocks.
    pub cfg_test_mod_lines: Vec<(usize, usize)>,
    /// `(start_line, kind)` for top-level non-`#[cfg(test)]` items.
    pub non_test_item_lines: Vec<(usize, String)>,
    /// Identifier counts outside `use_declaration` trees and comments/string literals.
    pub ident_counts_non_use: BTreeMap<String, usize>,
}

/// Whether `path` belongs solely to tests, benches, or examples by path convention.
pub fn is_test_only_path(path: &str) -> bool {
    let parts: Vec<&str> = path.split('/').collect();
    for seg in &parts[..parts.len().saturating_sub(1)] {
        if matches!(*seg, "tests" | "benches" | "examples") {
            return true;
        }
    }
    let file_name = parts.last().copied().unwrap_or("");
    let stem = file_name.strip_suffix(".rs").unwrap_or(file_name);
    stem == "tests" || stem.ends_with("_tests") || stem.ends_with("_test")
}

/// Parse a Rust source string into a [`ParsedRustFile`].
pub fn parse_rust_file(src: &str) -> ParsedRustFile {
    let ast = parse(src, SupportLang::Rust);
    let root = ast.root();
    let mut out = ParsedRustFile::default();
    let file_scope = (0usize, src.len());

    walk_item_list(
        &root,
        src,
        WalkCtx {
            owner_type: None,
            is_trait_impl: false,
            in_cfg_test: false,
            in_inline_mod: false,
            header_chain: String::new(),
            scope_bytes: file_scope,
            inherited_allows: BTreeSet::new(),
            is_file_top_level: true,
        },
        &mut out,
    );

    collect_non_use_idents(&root, false, &mut out.ident_counts_non_use);
    out
}

#[derive(Clone)]
struct WalkCtx {
    owner_type: Option<String>,
    is_trait_impl: bool,
    in_cfg_test: bool,
    in_inline_mod: bool,
    header_chain: String,
    scope_bytes: (usize, usize),
    inherited_allows: BTreeSet<String>,
    is_file_top_level: bool,
}

fn walk_item_list(container: &SymbolNode<'_>, src: &str, ctx: WalkCtx, out: &mut ParsedRustFile) {
    let children: Vec<SymbolNode<'_>> = container.children().collect();
    let mut i = 0;
    while i < children.len() {
        let ch = &children[i];
        let kind = ch.kind();

        // Collect preceding contiguous attribute_item and /// doc comments for item nodes.
        if is_item_kind(kind.as_ref()) {
            let (attr_start_byte, attr_start_line, flags) =
                leading_attributes_and_docs(&children, i, src);
            let mut item_allows = ctx.inherited_allows.clone();
            item_allows.extend(flags.allows.iter().cloned());
            let in_cfg_test = ctx.in_cfg_test || flags.is_cfg_test;
            let vis = parse_visibility(ch);
            let start_line = ch.start_pos().line() + 1;
            let end_line = ch.end_pos().line() + 1;

            if ctx.is_file_top_level
                && !in_cfg_test
                && matches!(
                    kind.as_ref(),
                    "function_item"
                        | "struct_item"
                        | "enum_item"
                        | "impl_item"
                        | "trait_item"
                        | "const_item"
                        | "static_item"
                        | "type_item"
                )
            {
                out.non_test_item_lines
                    .push((start_line, kind.as_ref().to_string()));
            }

            match kind.as_ref() {
                "use_declaration" => {
                    push_leaf_span(out, ch, attr_start_byte, attr_start_line, &ctx.header_chain);
                    if let Some(arg) = ch.field("argument") {
                        let mut expanded = Vec::new();
                        expand_use_node(&arg, "", &mut expanded);
                        for entry in expanded {
                            let is_glob = entry.original_leaf == "*";
                            if ctx.is_file_top_level && !in_cfg_test && vis.is_non_private() {
                                if is_glob {
                                    out.has_pub_glob_reexport = true;
                                } else {
                                    record_declared_item(
                                        &mut out.declared_items,
                                        &entry.local_name,
                                        vis.clone(),
                                    );
                                }
                            }
                            out.uses.push(UseInfo {
                                full_path: entry.full_path,
                                local_name: entry.local_name,
                                original_leaf: entry.original_leaf,
                                alias: entry.alias,
                                is_glob,
                                vis: vis.clone(),
                                in_cfg_test,
                                allows: item_allows.clone(),
                                line: start_line,
                                scope_start_byte: ctx.scope_bytes.0,
                                scope_end_byte: ctx.scope_bytes.1,
                                in_inline_mod: ctx.in_inline_mod,
                            });
                        }
                    }
                }
                "struct_item" => {
                    push_leaf_span(out, ch, attr_start_byte, attr_start_line, &ctx.header_chain);
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        let (fields, field_vis, tuple_arity, is_unit) = extract_struct_body(ch);
                        if ctx.is_file_top_level && !in_cfg_test {
                            record_declared_item(&mut out.declared_items, &name, vis.clone());
                        }
                        out.structs.push(StructInfo {
                            name,
                            fields,
                            field_vis,
                            tuple_arity,
                            is_unit,
                            vis,
                            non_exhaustive: flags.non_exhaustive,
                            in_cfg_test,
                            allows: item_allows,
                            start_line,
                            end_line,
                        });
                    }
                }
                "enum_item" => {
                    push_leaf_span(out, ch, attr_start_byte, attr_start_line, &ctx.header_chain);
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        let variants = extract_enum_variants(ch);
                        if ctx.is_file_top_level && !in_cfg_test {
                            record_declared_item(&mut out.declared_items, &name, vis.clone());
                        }
                        out.enums.push(EnumInfo {
                            name,
                            variants,
                            vis,
                            non_exhaustive: flags.non_exhaustive,
                            in_cfg_test,
                            allows: item_allows,
                            start_line,
                            end_line,
                        });
                    }
                }
                "function_item" => {
                    push_leaf_span(out, ch, attr_start_byte, attr_start_line, &ctx.header_chain);
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        let (has_self, explicit_arity) = extract_fn_params(ch);
                        let return_type = ch
                            .field("return_type")
                            .map(|r| collapse_ws(r.text().as_ref()));
                        let header_line = extract_fn_header(ch, src);
                        if ctx.is_file_top_level && !in_cfg_test && ctx.owner_type.is_none() {
                            record_declared_item(&mut out.declared_items, &name, vis.clone());
                        }
                        let range = ch.range();
                        out.fns.push(FnInfo {
                            name,
                            owner_type: ctx.owner_type.clone(),
                            is_trait_impl: ctx.is_trait_impl,
                            has_self,
                            explicit_arity,
                            return_type,
                            header_line,
                            vis,
                            in_cfg_test,
                            is_test_fn: flags.is_test_fn,
                            allows: item_allows.clone(),
                            start_line,
                            end_line,
                            start_byte: range.start,
                            end_byte: range.end,
                        });
                        // Walk function body blocks for function-scoped `use` statements (and nested items).
                        if let Some(body) = ch.field("body") {
                            walk_block_for_scoped_uses(
                                &body,
                                in_cfg_test,
                                ctx.in_inline_mod,
                                &item_allows,
                                out,
                            );
                        }
                    }
                }
                "impl_item" => {
                    let owner_type = ch
                        .field("type")
                        .map(|t| extract_base_type_name(t.text().as_ref()))
                        .filter(|s| !s.is_empty());
                    let is_trait_impl = ch.field("trait").is_some();
                    if let Some(body) = ch.field("body") {
                        let hdr = format_container_header(ch, &body, src);
                        let chain = join_header_chain(&ctx.header_chain, &hdr);
                        let body_range = body.range();
                        walk_item_list(
                            &body,
                            src,
                            WalkCtx {
                                owner_type,
                                is_trait_impl,
                                in_cfg_test,
                                in_inline_mod: ctx.in_inline_mod,
                                header_chain: chain,
                                scope_bytes: (body_range.start, body_range.end),
                                inherited_allows: item_allows,
                                is_file_top_level: false,
                            },
                            out,
                        );
                    }
                }
                "trait_item" => {
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        if ctx.is_file_top_level && !in_cfg_test {
                            record_declared_item(&mut out.declared_items, &name, vis.clone());
                        }
                        out.others.push(OtherItemInfo {
                            kind: "trait".to_string(),
                            name,
                            vis,
                            in_cfg_test,
                            allows: item_allows.clone(),
                            start_line,
                            end_line,
                        });
                    }
                    if let Some(body) = ch.field("body") {
                        let hdr = format_container_header(ch, &body, src);
                        let chain = join_header_chain(&ctx.header_chain, &hdr);
                        let body_range = body.range();
                        walk_item_list(
                            &body,
                            src,
                            WalkCtx {
                                owner_type: ch.field("name").map(|n| n.text().to_string()),
                                is_trait_impl: true,
                                in_cfg_test,
                                in_inline_mod: ctx.in_inline_mod,
                                header_chain: chain,
                                scope_bytes: (body_range.start, body_range.end),
                                inherited_allows: item_allows,
                                is_file_top_level: false,
                            },
                            out,
                        );
                    } else {
                        push_leaf_span(
                            out,
                            ch,
                            attr_start_byte,
                            attr_start_line,
                            &ctx.header_chain,
                        );
                    }
                }
                "mod_item" => {
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        if ctx.is_file_top_level {
                            out.local_mods.insert(name.clone());
                            if !in_cfg_test {
                                record_declared_item(&mut out.declared_items, &name, vis.clone());
                            }
                        }
                        out.others.push(OtherItemInfo {
                            kind: "mod".to_string(),
                            name,
                            vis,
                            in_cfg_test,
                            allows: item_allows.clone(),
                            start_line,
                            end_line,
                        });
                    }
                    if let Some(body) = ch.field("body") {
                        if ctx.is_file_top_level && flags.is_cfg_test {
                            out.cfg_test_mod_lines.push((start_line, end_line));
                        }
                        let hdr = format_container_header(ch, &body, src);
                        let chain = join_header_chain(&ctx.header_chain, &hdr);
                        let body_range = body.range();
                        walk_item_list(
                            &body,
                            src,
                            WalkCtx {
                                owner_type: None,
                                is_trait_impl: false,
                                in_cfg_test,
                                in_inline_mod: true,
                                header_chain: chain,
                                scope_bytes: (body_range.start, body_range.end),
                                inherited_allows: item_allows,
                                is_file_top_level: false,
                            },
                            out,
                        );
                    } else {
                        push_leaf_span(
                            out,
                            ch,
                            attr_start_byte,
                            attr_start_line,
                            &ctx.header_chain,
                        );
                    }
                }
                "const_item" | "static_item" | "type_item" | "macro_definition" => {
                    push_leaf_span(out, ch, attr_start_byte, attr_start_line, &ctx.header_chain);
                    if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                        let effective_vis =
                            if kind.as_ref() == "macro_definition" && flags.macro_export {
                                Visibility::Public
                            } else {
                                vis.clone()
                            };
                        if ctx.is_file_top_level && !in_cfg_test {
                            record_declared_item(
                                &mut out.declared_items,
                                &name,
                                effective_vis.clone(),
                            );
                        }
                        let short_kind = match kind.as_ref() {
                            "const_item" => "const",
                            "static_item" => "static",
                            "type_item" => "type",
                            _ => "macro_definition",
                        };
                        out.others.push(OtherItemInfo {
                            kind: short_kind.to_string(),
                            name,
                            vis: effective_vis,
                            in_cfg_test,
                            allows: item_allows,
                            start_line,
                            end_line,
                        });
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
}

/// Recursively scan a function/block body for block-scoped `use_declaration` nodes,
/// recording their lexical block byte range so alias resolution (e.g. `use Enum as K;`
/// inside a function or match arm block) applies accurately.
fn walk_block_for_scoped_uses(
    block: &SymbolNode<'_>,
    in_cfg_test: bool,
    in_inline_mod: bool,
    inherited_allows: &BTreeSet<String>,
    out: &mut ParsedRustFile,
) {
    let scope_range = block.range();
    let children: Vec<SymbolNode<'_>> = block.children().collect();
    for (idx, ch) in children.iter().enumerate() {
        match ch.kind().as_ref() {
            "use_declaration" => {
                let (_, _, flags) = leading_attributes_and_docs(&children, idx, "");
                let mut allows = inherited_allows.clone();
                allows.extend(flags.allows);
                let vis = parse_visibility(ch);
                let line = ch.start_pos().line() + 1;
                if let Some(arg) = ch.field("argument") {
                    let mut expanded = Vec::new();
                    expand_use_node(&arg, "", &mut expanded);
                    for entry in expanded {
                        let is_glob = entry.original_leaf == "*";
                        out.uses.push(UseInfo {
                            full_path: entry.full_path,
                            local_name: entry.local_name,
                            original_leaf: entry.original_leaf,
                            alias: entry.alias,
                            is_glob,
                            vis: vis.clone(),
                            in_cfg_test: in_cfg_test || flags.is_cfg_test,
                            allows: allows.clone(),
                            line,
                            scope_start_byte: scope_range.start,
                            scope_end_byte: scope_range.end,
                            in_inline_mod,
                        });
                    }
                }
            }
            "block" => {
                walk_block_for_scoped_uses(ch, in_cfg_test, in_inline_mod, inherited_allows, out);
            }
            _ => {
                walk_descendants_for_blocks(ch, in_cfg_test, in_inline_mod, inherited_allows, out);
            }
        }
    }
}

fn walk_descendants_for_blocks(
    node: &SymbolNode<'_>,
    in_cfg_test: bool,
    in_inline_mod: bool,
    inherited_allows: &BTreeSet<String>,
    out: &mut ParsedRustFile,
) {
    for ch in node.children() {
        if ch.kind().as_ref() == "block" {
            walk_block_for_scoped_uses(&ch, in_cfg_test, in_inline_mod, inherited_allows, out);
        } else if ch.is_named() {
            walk_descendants_for_blocks(&ch, in_cfg_test, in_inline_mod, inherited_allows, out);
        }
    }
}

fn is_item_kind(kind: &str) -> bool {
    matches!(
        kind,
        "use_declaration"
            | "struct_item"
            | "enum_item"
            | "function_item"
            | "impl_item"
            | "trait_item"
            | "mod_item"
            | "const_item"
            | "static_item"
            | "type_item"
            | "macro_definition"
    )
}

fn record_declared_item(map: &mut BTreeMap<String, Visibility>, name: &str, vis: Visibility) {
    if name.is_empty() {
        return;
    }
    match map.get(name) {
        Some(existing) if existing.rank() >= vis.rank() => {}
        _ => {
            map.insert(name.to_string(), vis);
        }
    }
}

fn push_leaf_span(
    out: &mut ParsedRustFile,
    node: &SymbolNode<'_>,
    attr_start_byte: usize,
    attr_start_line: usize,
    header_chain: &str,
) {
    let range = node.range();
    out.leaf_spans.push(LeafSpan {
        start_byte: attr_start_byte.min(range.start),
        end_byte: range.end,
        start_line: attr_start_line.min(node.start_pos().line() + 1),
        end_line: node.end_pos().line() + 1,
        enclosing_header: header_chain.to_string(),
    });
}

/// Walk backwards from `item_idx` through contiguous `attribute_item` and `///` doc
/// comments (breaking on plain `//` comments or any other node).
fn leading_attributes_and_docs(
    siblings: &[SymbolNode<'_>],
    item_idx: usize,
    _src: &str,
) -> (usize, usize, AttrFlags) {
    let item = &siblings[item_idx];
    let mut start_byte = item.range().start;
    let mut start_line = item.start_pos().line() + 1;
    let mut flags = AttrFlags::default();

    let mut j = item_idx;
    while j > 0 {
        j -= 1;
        let prev = &siblings[j];
        let pk = prev.kind();
        if pk.as_ref() == "attribute_item" {
            start_byte = prev.range().start;
            start_line = prev.start_pos().line() + 1;
            parse_attr_flags(prev.text().as_ref(), &mut flags);
        } else if pk.as_ref() == "line_comment" {
            let txt = prev.text();
            if txt.starts_with("///") && !txt.starts_with("////") {
                start_byte = prev.range().start;
                start_line = prev.start_pos().line() + 1;
            } else {
                break;
            }
        } else if pk.as_ref() == "block_comment" {
            let txt = prev.text();
            if txt.starts_with("/**") && !txt.starts_with("/***") {
                start_byte = prev.range().start;
                start_line = prev.start_pos().line() + 1;
            } else {
                break;
            }
        } else {
            break;
        }
    }

    (start_byte, start_line, flags)
}

pub fn parse_attr_flags(attr_text: &str, flags: &mut AttrFlags) {
    let compact: String = attr_text.chars().filter(|c| !c.is_whitespace()).collect();
    if compact.contains("cfg(test)")
        || compact.contains("cfg(any(test,")
        || compact.contains(",test))")
        || compact.contains(",test,")
    {
        flags.is_cfg_test = true;
    }
    if compact.contains("non_exhaustive") {
        flags.non_exhaustive = true;
    }
    if compact.contains("macro_export") {
        flags.macro_export = true;
    }
    // #[test], #[tokio::test], #[tokio::test(...)], #[rstest::rstest]
    if let Some(inner) = compact.strip_prefix("#[").and_then(|s| s.strip_suffix(']')) {
        let head = inner.split('(').next().unwrap_or(inner);
        if head == "test" || head.ends_with("::test") {
            flags.is_test_fn = true;
        }
        if let Some(rest) = inner
            .strip_prefix("allow(")
            .and_then(|s| s.strip_suffix(')'))
        {
            for part in rest.split(',') {
                let p = part.trim();
                if !p.is_empty() {
                    flags.allows.insert(p.to_string());
                }
            }
        }
    }
}

pub fn parse_visibility(node: &SymbolNode<'_>) -> Visibility {
    for ch in node.children() {
        if ch.kind().as_ref() == "visibility_modifier" {
            let txt = collapse_ws(ch.text().as_ref());
            if txt == "pub" {
                return Visibility::Public;
            }
            if txt == "pub(crate)" || txt == "pub(in crate)" {
                return Visibility::PubCrate;
            }
            if txt == "pub(super)" || txt == "pub(in super)" {
                return Visibility::PubSuper;
            }
            if txt == "pub(self)" {
                return Visibility::Private;
            }
            if let Some(inner) = txt.strip_prefix("pub(").and_then(|s| s.strip_suffix(')')) {
                let scope = inner.strip_prefix("in ").unwrap_or(inner).trim();
                if scope == "crate" {
                    return Visibility::PubCrate;
                }
                if scope == "super" {
                    return Visibility::PubSuper;
                }
                return Visibility::PubIn(scope.to_string());
            }
            return Visibility::Public;
        }
    }
    Visibility::Private
}

fn extract_struct_body(
    node: &SymbolNode<'_>,
) -> (
    Vec<String>,
    BTreeMap<String, Visibility>,
    Option<usize>,
    bool,
) {
    if let Some(body) = node.field("body") {
        match body.kind().as_ref() {
            "field_declaration_list" => {
                let mut fields = Vec::new();
                let mut field_vis = BTreeMap::new();
                for ch in body.children() {
                    if ch.kind().as_ref() == "field_declaration" {
                        if let Some(name) = ch.field("name").map(|n| n.text().to_string()) {
                            field_vis.insert(name.clone(), parse_visibility(&ch));
                            fields.push(name);
                        }
                    }
                }
                return (fields, field_vis, None, false);
            }
            "ordered_field_declaration_list" => {
                let arity = body
                    .children()
                    .filter(|c| {
                        c.is_named()
                            && !matches!(
                                c.kind().as_ref(),
                                "visibility_modifier"
                                    | "attribute_item"
                                    | "line_comment"
                                    | "block_comment"
                            )
                    })
                    .count();
                return (Vec::new(), BTreeMap::new(), Some(arity), false);
            }
            _ => {}
        }
    }
    (Vec::new(), BTreeMap::new(), None, true)
}

fn extract_enum_variants(node: &SymbolNode<'_>) -> Vec<EnumVariantInfo> {
    let mut variants = Vec::new();
    let Some(body) = node.field("body") else {
        return variants;
    };
    for ch in body.children() {
        if ch.kind().as_ref() != "enum_variant" {
            continue;
        }
        let Some(name) = ch.field("name").map(|n| n.text().to_string()) else {
            continue;
        };
        let mut fields = Vec::new();
        let mut tuple_arity = None;
        if let Some(vbody) = ch.field("body") {
            match vbody.kind().as_ref() {
                "field_declaration_list" => {
                    for fch in vbody.children() {
                        if fch.kind().as_ref() == "field_declaration" {
                            if let Some(fname) = fch.field("name").map(|n| n.text().to_string()) {
                                fields.push(fname);
                            }
                        }
                    }
                }
                "ordered_field_declaration_list" => {
                    tuple_arity = Some(
                        vbody
                            .children()
                            .filter(|c| {
                                c.is_named()
                                    && !matches!(
                                        c.kind().as_ref(),
                                        "visibility_modifier"
                                            | "attribute_item"
                                            | "line_comment"
                                            | "block_comment"
                                    )
                            })
                            .count(),
                    );
                }
                _ => {}
            }
        }
        variants.push(EnumVariantInfo {
            name,
            fields,
            tuple_arity,
        });
    }
    variants
}

fn extract_fn_params(node: &SymbolNode<'_>) -> (bool, usize) {
    let Some(params) = node.field("parameters") else {
        return (false, 0);
    };
    let mut has_self = false;
    let mut explicit_arity = 0usize;
    for ch in params.children() {
        match ch.kind().as_ref() {
            "self_parameter" => has_self = true,
            "parameter" => explicit_arity += 1,
            _ => {}
        }
    }
    (has_self, explicit_arity)
}

fn extract_fn_header(node: &SymbolNode<'_>, src: &str) -> String {
    let start = node.range().start;
    let end = node
        .field("body")
        .map(|b| b.range().start)
        .unwrap_or_else(|| node.range().end);
    let raw = src.get(start..end).unwrap_or("");
    collapse_ws(raw)
}

fn format_container_header(node: &SymbolNode<'_>, body: &SymbolNode<'_>, src: &str) -> String {
    let start = node.range().start;
    let end = body.range().start;
    let raw = collapse_ws(src.get(start..end).unwrap_or(""));
    let truncated = truncate_chars(&raw, 180);
    format!("{truncated} {{")
}

fn join_header_chain(parent: &str, child: &str) -> String {
    if parent.is_empty() {
        child.to_string()
    } else {
        format!("{parent} > {child}")
    }
}

pub fn extract_base_type_name(type_text: &str) -> String {
    let no_generics = type_text.split('<').next().unwrap_or(type_text).trim();
    let stripped = no_generics
        .trim_start_matches('&')
        .trim_start_matches("mut ")
        .trim();
    stripped
        .rsplit("::")
        .next()
        .unwrap_or(stripped)
        .trim()
        .to_string()
}

pub fn collapse_ws(text: &str) -> String {
    text.split_whitespace().collect::<Vec<_>>().join(" ")
}

pub fn truncate_chars(text: &str, max_chars: usize) -> String {
    let mut chars = text.chars();
    let taken: String = chars.by_ref().take(max_chars).collect();
    if chars.next().is_some() {
        taken
    } else {
        text.to_string()
    }
}

struct ExpandedUse {
    full_path: String,
    local_name: String,
    original_leaf: String,
    alias: Option<String>,
}

fn join_use_prefix(prefix: &str, seg: &str) -> String {
    let seg = seg.trim().trim_start_matches("::");
    if prefix.is_empty() {
        seg.to_string()
    } else if seg.is_empty() {
        prefix.to_string()
    } else {
        format!("{prefix}::{seg}")
    }
}

fn expand_use_node(node: &SymbolNode<'_>, prefix: &str, out: &mut Vec<ExpandedUse>) {
    match node.kind().as_ref() {
        "identifier" | "crate" | "super" | "self" | "metavariable" => {
            let seg = node.text();
            let seg = seg.trim();
            if seg == "self" {
                if !prefix.is_empty() {
                    let leaf = prefix.rsplit("::").next().unwrap_or(prefix).to_string();
                    out.push(ExpandedUse {
                        full_path: prefix.to_string(),
                        local_name: leaf.clone(),
                        original_leaf: leaf,
                        alias: None,
                    });
                }
            } else {
                let full = join_use_prefix(prefix, seg);
                out.push(ExpandedUse {
                    full_path: full,
                    local_name: seg.to_string(),
                    original_leaf: seg.to_string(),
                    alias: None,
                });
            }
        }
        "scoped_identifier" => {
            let full = join_use_prefix(prefix, node.text().as_ref());
            let leaf = full.rsplit("::").next().unwrap_or(&full).to_string();
            out.push(ExpandedUse {
                full_path: full,
                local_name: leaf.clone(),
                original_leaf: leaf,
                alias: None,
            });
        }
        "use_as_clause" => {
            let alias = node.field("alias").map(|a| a.text().trim().to_string());
            if let Some(path_node) = node.field("path") {
                let path_txt = path_node.text();
                let path_txt = path_txt.trim();
                let full = if path_txt == "self" {
                    prefix.to_string()
                } else {
                    join_use_prefix(prefix, path_txt)
                };
                let orig = full.rsplit("::").next().unwrap_or(&full).to_string();
                let local = alias.clone().unwrap_or_else(|| orig.clone());
                if !full.is_empty() {
                    out.push(ExpandedUse {
                        full_path: full,
                        local_name: local,
                        original_leaf: orig,
                        alias,
                    });
                }
            }
        }
        "use_wildcard" => {
            // `use foo::bar::*;` -> child before `*` is the path
            let raw = node.text();
            let base = raw
                .trim()
                .trim_end_matches('*')
                .trim_end_matches("::")
                .trim();
            let full = join_use_prefix(&join_use_prefix(prefix, base), "*");
            out.push(ExpandedUse {
                full_path: full,
                local_name: "*".to_string(),
                original_leaf: "*".to_string(),
                alias: None,
            });
        }
        "scoped_use_list" => {
            let next_prefix = match node.field("path") {
                Some(p) => join_use_prefix(prefix, p.text().as_ref()),
                None => prefix.to_string(),
            };
            if let Some(list) = node.field("list") {
                expand_use_node(&list, &next_prefix, out);
            }
        }
        "use_list" => {
            for ch in node.children() {
                if ch.is_named() {
                    expand_use_node(&ch, prefix, out);
                }
            }
        }
        _ => {}
    }
}

fn collect_non_use_idents(
    node: &SymbolNode<'_>,
    in_use: bool,
    counts: &mut BTreeMap<String, usize>,
) {
    let kind = node.kind();
    let k = kind.as_ref();
    if k == "use_declaration"
        || k == "line_comment"
        || k == "block_comment"
        || k == "string_literal"
        || k == "raw_string_literal"
    {
        return;
    }
    if !in_use && matches!(k, "identifier" | "type_identifier" | "field_identifier") {
        let txt = node.text();
        *counts.entry(txt.to_string()).or_insert(0) += 1;
        return;
    }
    for ch in node.children() {
        collect_non_use_idents(&ch, in_use, counts);
    }
}
