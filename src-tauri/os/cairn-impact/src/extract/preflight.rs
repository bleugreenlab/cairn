use super::preflight_types::{
    CoverageReason, PreflightFinding, SourceLocation, StaticPreflightResult,
};
use crate::extract::{
    diff::{DiffError, FileDiff},
    language::{children, nodes, text, Language},
    rust,
    snapshot::{validate, Snapshot},
    typescript,
};
use std::collections::BTreeSet;
use tree_sitter::Node;

fn proof_language(path: &str) -> Option<Language> {
    Language::for_path(path)
        .filter(|lang| matches!(lang, Language::Rust | Language::TypeScript | Language::Tsx))
}

fn has_token(n: Node<'_>, kind: &str) -> bool {
    let mut cursor = n.walk();
    let found = n.children(&mut cursor).any(|child| child.kind() == kind);
    found
}

fn proof_source<'a>(
    lang: Language,
    path: &str,
    bytes: &'a [u8],
) -> Result<(&'a str, tree_sitter::Tree), &'static str> {
    let src = std::str::from_utf8(bytes).map_err(|_| "non_utf8_source")?;
    if generated(path, src) {
        return Err("generated_source");
    }
    let tree = lang.parse(src).ok_or("parse_unavailable")?;
    if tree.root_node().has_error() {
        return Err("parse_recovery");
    }
    for n in nodes(tree.root_node()) {
        if matches!(
            n.kind(),
            "attribute_item"
                | "inner_attribute_item"
                | "macro_invocation"
                | "macro_definition"
                | "ambient_declaration"
        ) || n.kind() == "use_wildcard"
            || lang == Language::Rust
                && n.kind() == "use_declaration"
                && children(n).any(|v| v.kind() == "visibility_modifier")
            || lang != Language::Rust
                && n.kind() == "export_statement"
                && (n.child_by_field_name("source").is_some()
                    || children(n).any(|v| v.kind() == "export_clause")
                    || has_token(n, "="))
        {
            return Err("unsupported_binding");
        }
    }
    Ok((src, tree))
}

#[derive(Debug)]
struct Binding<'a> {
    spec: &'a str,
    name: &'a str,
    local: &'a str,
    site: Node<'a>,
}

fn bindings<'a>(lang: Language, root: Node<'a>, src: &'a str) -> Vec<Binding<'a>> {
    let mut out = Vec::new();
    for n in children(root) {
        if lang == Language::Rust {
            if n.kind() != "use_declaration" {
                continue;
            }
            let Some(arg) = n.child_by_field_name("argument") else {
                continue;
            };
            let path = if arg.kind() == "use_as_clause" {
                arg.child_by_field_name("path")
            } else {
                Some(arg)
            };
            let Some(path) = path.filter(|p| p.kind() == "scoped_identifier") else {
                continue;
            };
            let Some(name) = path.child_by_field_name("name") else {
                continue;
            };
            let Some(spec) = path
                .child_by_field_name("path")
                .and_then(|p| text(p, src).strip_prefix("crate::"))
            else {
                continue;
            };
            if !spec.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
                continue;
            }
            let site = arg.child_by_field_name("alias").unwrap_or(name);
            out.push(Binding {
                spec,
                name: text(name, src),
                local: text(site, src),
                site,
            });
        } else {
            if n.kind() != "import_statement"
                || text(n, src).trim_start().starts_with("import type ")
            {
                continue;
            }
            let Some(spec) = typescript::specifier(n, src) else {
                continue;
            };
            if !spec.starts_with("./") && !spec.starts_with("../") {
                continue;
            }
            for item in nodes(n)
                .into_iter()
                .filter(|n| n.kind() == "import_specifier")
            {
                if text(item, src).starts_with("type ") {
                    continue;
                }
                let Some(name) = item
                    .child_by_field_name("name")
                    .filter(|n| n.kind() == "identifier")
                else {
                    continue;
                };
                let site = item.child_by_field_name("alias").unwrap_or(name);
                out.push(Binding {
                    spec,
                    name: text(name, src),
                    local: text(site, src),
                    site,
                });
            }
        }
    }
    out
}

fn resolve(lang: Language, path: &str, spec: &str, s: &Snapshot) -> Option<Vec<String>> {
    if lang != Language::Rust {
        if s.keys().any(|p| {
            p.rsplit('/').next().is_some_and(|f| {
                f == "package.json" || f.starts_with("tsconfig") || f.starts_with("jsconfig")
            })
        }) {
            return None;
        }

        if spec.rsplit('/').next().is_none_or(|p| {
            p.contains('.') && !p.ends_with(".ts") && !p.ends_with(".tsx") || p == "." || p == ".."
        }) {
            return None;
        }
        let mut depth = path.matches('/').count();
        for part in spec.split('/') {
            match part {
                "." => {}
                ".." => depth = depth.checked_sub(1)?,
                "" => return None,
                _ => depth += 1,
            }
        }
        if s.keys().any(|p| {
            p.ends_with(".mts") || p.ends_with(".cts") || p.ends_with(".mjs") || p.ends_with(".cjs")
        }) {
            return None;
        }
        return typescript::proof_candidates(path, spec, s);
    }
    let dir = rust::source_root(path)?;
    let lib = format!("{dir}lib.rs");
    let bin = format!("{dir}main.rs");
    let root = match (s.get(&lib), s.get(&bin)) {
        (Some(_), None) => lib,
        (None, Some(_)) => bin,
        _ => return None,
    };
    let manifests = [
        format!("{}Cargo.toml", dir.trim_end_matches("src/")),
        "Cargo.toml".into(),
    ];
    for manifest in manifests.iter().filter_map(|p| s.get(p)) {
        let manifest = std::str::from_utf8(manifest).ok()?;
        if manifest.lines().any(|line| {
            let line = line.trim();
            line.starts_with("[lib")
                || line.starts_with("[[bin")
                || line.starts_with("build")
                || line.starts_with("autolib")
                || line.starts_with("autobins")
        }) {
            return None;
        }
    }
    if s.contains_key(&format!("{}build.rs", dir.trim_end_matches("src/"))) {
        return None;
    }
    let (src, t) = proof_source(lang, &root, s.get(&root)?).ok()?;
    let top_level_modules: Vec<_> = children(t.root_node())
        .filter(|n| n.kind() == "mod_item" && n.child_by_field_name("body").is_none())
        .filter_map(|n| n.child_by_field_name("name").map(|name| text(name, src)))
        .collect();
    let imports_are_in_crate = path == root
        || top_level_modules
            .iter()
            .any(|m| rust::candidates(&dir, m, s) == [path]);
    if !imports_are_in_crate {
        return None;
    }
    match top_level_modules.iter().filter(|m| **m == spec).count() {
        1 => {
            let files = rust::candidates(&dir, spec, s);

            (!files.is_empty()).then_some(files)
        }
        0 => None,
        _ => None,
    }
}

fn definitions<'a>(lang: Language, root: Node<'a>, src: &str, name: &str) -> (Vec<Node<'a>>, bool) {
    let mut result = Vec::new();
    let mut uncertain = false;
    for n in children(root) {
        let candidates = if lang != Language::Rust && n.kind() == "export_statement" {
            if has_token(n, "default") {
                continue;
            }
            children(n).collect::<Vec<_>>()
        } else {
            vec![n]
        };
        for candidate in candidates {
            if matches!(
                candidate.kind(),
                "lexical_declaration" | "variable_declaration"
            ) {
                for var in children(candidate).filter(|d| d.kind() == "variable_declarator") {
                    if let Some(id) = var.child_by_field_name("name") {
                        if id.kind() != "identifier" {
                            uncertain = true;
                        }
                        if text(id, src) == name && n.kind() == "export_statement" {
                            result.push(var);
                        }
                    }
                }
            } else if candidate
                .child_by_field_name("name")
                .is_some_and(|id| text(id, src) == name)
                && (lang == Language::Rust || n.kind() == "export_statement")
            {
                result.push(candidate);
            }
        }
    }
    (result, uncertain)
}

fn arity(lang: Language, n: Node<'_>) -> Option<usize> {
    if !matches!(n.kind(), "function_item" | "function_declaration") {
        return None;
    }
    let params = n.child_by_field_name("parameters")?;
    let mut arity = 0;
    for (index, p) in children(params).filter(|p| !p.is_extra()).enumerate() {
        if lang == Language::Rust && p.kind() != "parameter"
            || lang != Language::Rust
                && (p.kind() != "required_parameter"
                    || p.child_by_field_name("value").is_some()
                    || nodes(p)
                        .iter()
                        .any(|x| matches!(x.kind(), "rest_pattern" | "assignment_pattern")))
        {
            return None;
        }

        if lang != Language::Rust
            && index == 0
            && p.child_by_field_name("pattern")
                .is_some_and(|n| n.kind() == "this")
            && p.child_by_field_name("type").is_some()
        {
            continue;
        }
        arity += 1;
    }
    Some(arity)
}

fn calls<'a>(root: Node<'a>, src: &str, b: &Binding<'a>) -> Option<Vec<(Node<'a>, usize)>> {
    let mut out = Vec::new();
    for n in nodes(root) {
        if !matches!(
            n.kind(),
            "identifier"
                | "type_identifier"
                | "shorthand_property_identifier"
                | "shorthand_property_identifier_pattern"
        ) || text(n, src) != b.local
            || n == b.site
        {
            continue;
        }
        let parent = n.parent()?;
        if parent.kind() == "import_specifier" || parent.kind() == "use_as_clause" {
            continue;
        }

        if parent.kind() != "call_expression" || parent.child_by_field_name("function") != Some(n) {
            return None;
        }
        if children(parent).any(|c| c.kind() == "optional_chain") {
            continue;
        }
        let args = parent.child_by_field_name("arguments")?;
        if src[n.end_byte()..args.start_byte()].contains("?.") {
            continue;
        }
        if children(args).any(|a| a.kind() == "spread_element") {
            continue;
        }
        out.push((n, children(args).filter(|a| !a.is_extra()).count()));
    }
    Some(out)
}

fn generated(path: &str, src: &str) -> bool {
    path.split('/')
        .any(|p| matches!(p, "node_modules" | "target" | "dist" | "generated"))
        || path.ends_with(".d.ts")
        || src.lines().take(5).any(|line| {
            let lower = line.to_ascii_lowercase();
            lower.contains("@generated")
                || lower.contains("do not edit")
                || lower.contains("code generated")
        })
}

#[cfg(test)]
pub fn preflight(
    files: &[FileDiff],
    before: &Snapshot,
    after: &Snapshot,
) -> Result<StaticPreflightResult, DiffError> {
    check(files, before, after, before)
}

pub fn preflight_with_importers(
    files: &[FileDiff],
    before: &Snapshot,
    after: &Snapshot,
    candidate_importers: &BTreeSet<String>,
) -> Result<StaticPreflightResult, DiffError> {
    let importers = candidate_importers
        .iter()
        .filter_map(|path| before.get_key_value(path));
    check(files, before, after, importers)
}

fn check<'a>(
    files: &[FileDiff],
    before: &'a Snapshot,
    after: &Snapshot,
    importers: impl IntoIterator<Item = (&'a String, &'a Vec<u8>)>,
) -> Result<StaticPreflightResult, DiffError> {
    validate(files, before, after)?;
    let mut findings = Vec::new();
    let mut coverage = Vec::new();
    let mut note = |file: &str, reason: &str| {
        coverage.push(CoverageReason {
            file: file.into(),
            reason: reason.into(),
        })
    };
    for f in files {
        for (path, snapshot) in [(f.before.as_ref(), before), (f.after.as_ref(), after)] {
            let Some(path) = path else {
                continue;
            };
            let Some(lang) = proof_language(path) else {
                note(path, "unsupported_language");
                continue;
            };
            if let Err(reason) = proof_source(lang, path, &snapshot[path]) {
                note(path, reason);
            }
        }
    }

    for (path, bytes) in importers {
        if after.get(path) != Some(bytes) {
            continue;
        }
        let Some(lang) = proof_language(path) else {
            continue;
        };
        let (src, t) = match proof_source(lang, path, bytes) {
            Ok(source) => source,
            Err(reason) => {
                note(path, reason);
                continue;
            }
        };
        let imports = bindings(lang, t.root_node(), src);
        let import_kind = if lang == Language::Rust {
            "use_declaration"
        } else {
            "import_statement"
        };
        let import_nodes: Vec<_> = nodes(t.root_node())
            .into_iter()
            .filter(|n| n.kind() == import_kind)
            .collect();
        if import_nodes.iter().any(|n| {
            !imports
                .iter()
                .any(|binding| n.byte_range().contains(&binding.site.start_byte()))
        }) {
            note(path, "unsupported_import_form");
        }
        for b in &imports {
            if imports
                .iter()
                .filter(|other| other.local == b.local)
                .count()
                != 1
            {
                note(path, "ambiguous_import");
                continue;
            }
            let duplicate_import = import_nodes.iter().copied().any(|n| {
                !n.byte_range().contains(&b.site.start_byte())
                    && nodes(n).iter().any(|name| {
                        matches!(name.kind(), "identifier" | "type_identifier")
                            && text(*name, src) == b.local
                    })
            });
            if duplicate_import {
                note(path, "ambiguous_import");
                continue;
            }

            if children(t.root_node()).any(|n| {
                n.child_by_field_name("name")
                    .is_some_and(|name| text(name, src) == b.local)
                    || matches!(n.kind(), "lexical_declaration" | "variable_declaration")
                        && nodes(n)
                            .iter()
                            .any(|x| x.kind() == "identifier" && text(*x, src) == b.local)
            }) {
                note(path, "ambiguous_import");
                continue;
            }
            let Some(old) = resolve(lang, path, b.spec, before) else {
                note(path, "unsupported_resolution");
                continue;
            };
            let [old_path] = old.as_slice() else {
                note(path, "unproven_old_module");
                continue;
            };
            let (old_src, old_tree) = match proof_source(lang, old_path, &before[old_path]) {
                Ok(source) => source,
                Err(reason) => {
                    note(old_path, reason);
                    continue;
                }
            };
            let (old_defs, uncertain) = definitions(lang, old_tree.root_node(), old_src, b.name);
            let [old_def] = old_defs.as_slice() else {
                note(old_path, "unproven_old_declaration");
                continue;
            };
            if uncertain || lang == Language::Rust && !rust::public(*old_def, old_src) {
                note(old_path, "unproven_old_declaration");
                continue;
            }

            let mut fire = |id: &str, site: Node<'_>, decl_file: &str, decl: Node<'_>| {
                findings.push(PreflightFinding {
                    check_id: id.into(),
                    file: path.clone(),
                    line: (site.start_position().row + 1) as u64,
                    symbol: b.name.into(),
                    declaration: SourceLocation {
                        file: decl_file.into(),
                        line: (decl.start_position().row + 1) as u64,
                    },
                })
            };
            let Some(new) = resolve(lang, path, b.spec, after) else {
                note(path, "unsupported_resolution");
                continue;
            };
            if new.is_empty() {
                fire("broken_relative_module", b.site, old_path, *old_def);
                continue;
            }
            let [new_path] = new.as_slice() else {
                note(path, "ambiguous_new_module");
                continue;
            };
            if new_path == old_path && after.get(new_path) == before.get(old_path) {
                continue;
            }
            let (new_src, new_tree) = match proof_source(lang, new_path, &after[new_path]) {
                Ok(source) => source,
                Err(reason) => {
                    note(new_path, reason);
                    continue;
                }
            };
            let (new_defs, uncertain) = definitions(lang, new_tree.root_node(), new_src, b.name);
            if uncertain || new_defs.len() > 1 {
                note(new_path, "ambiguous_new_declaration");
                continue;
            }
            if lang == Language::Rust
                && new_defs.first().is_some_and(|n| !rust::public(*n, new_src))
            {
                note(new_path, "unsupported_visibility");
                continue;
            }
            if new_defs.is_empty() {
                fire("deleted_export", b.site, old_path, *old_def);
                continue;
            }
            let new_def = new_defs[0];
            if let (Some(a), Some(b_count)) = (arity(lang, *old_def), arity(lang, new_def)) {
                if a != b_count {
                    if let Some(calls) = calls(t.root_node(), src, b) {
                        for (site, count) in calls {
                            if count == a {
                                fire("fixed_arity_mismatch", site, new_path, new_def);
                            }
                        }
                    } else {
                        note(path, "unproven_call_binding");
                    }
                }
            } else if matches!(old_def.kind(), "function_declaration" | "function_item") {
                note(new_path, "unsupported_signature");
            }
        }
    }
    findings.sort_by(|a, b| {
        (&a.file, a.line, &a.check_id, &a.symbol).cmp(&(&b.file, b.line, &b.check_id, &b.symbol))
    });
    coverage.sort_by(|a, b| (&a.file, &a.reason).cmp(&(&b.file, &b.reason)));
    coverage.dedup_by(|a, b| a.file == b.file && a.reason == b.reason);
    Ok(StaticPreflightResult::new(findings, coverage))
}
