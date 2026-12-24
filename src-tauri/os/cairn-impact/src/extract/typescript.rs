use crate::extract::{
    language::{text, Declared},
    snapshot::Snapshot,
};
use tree_sitter::Node;

pub(crate) fn declared(n: Node<'_>) -> Option<Declared<'_>> {
    if !matches!(
        n.kind(),
        "function_declaration"
            | "function_signature"
            | "class_declaration"
            | "interface_declaration"
            | "type_alias_declaration"
            | "enum_declaration"
            | "variable_declarator"
    ) {
        return None;
    }
    let exported = exported(n);
    let span = match n.parent() {
        Some(p) if exported && p.kind() == "export_statement" => p,
        Some(p) if exported && n.kind() == "variable_declarator" => p.parent()?,
        _ => n,
    };
    Some(Declared {
        name: n
            .child_by_field_name("name")
            .or_else(|| n.child_by_field_name("type"))?,
        exported,
        span,
    })
}

pub(crate) fn exported(n: Node<'_>) -> bool {
    n.parent().is_some_and(|p| {
        p.kind() == "export_statement"
            || p.kind() == "lexical_declaration"
                && p.parent().is_some_and(|x| x.kind() == "export_statement")
    })
}

pub(crate) fn specifier<'a>(n: Node<'_>, src: &'a str) -> Option<&'a str> {
    let s = text(n.child_by_field_name("source")?, src);
    let quote = s.chars().next()?;
    if !matches!(quote, '\'' | '"') || s.contains('\\') {
        return None;
    }
    s.strip_prefix(quote)?.strip_suffix(quote)
}

pub(crate) fn candidates(importer: &str, spec: &str, s: &Snapshot) -> Vec<String> {
    candidate_paths(importer, spec)
        .into_iter()
        .filter(|p| s.contains_key(p))
        .collect()
}

pub(crate) fn proof_candidates(importer: &str, spec: &str, s: &Snapshot) -> Option<Vec<String>> {
    let paths = candidate_paths(importer, spec);
    if paths
        .iter()
        .any(|p| p.match_indices('/').any(|(i, _)| s.contains_key(&p[..i])))
    {
        return None;
    }
    Some(paths.into_iter().filter(|p| s.contains_key(p)).collect())
}

fn candidate_paths(importer: &str, spec: &str) -> Vec<String> {
    if !spec.starts_with("./") && !spec.starts_with("../") {
        return Vec::new();
    }
    let mut path: Vec<_> = importer.split('/').collect();
    path.pop();
    for p in spec.split('/') {
        match p {
            "." => {}
            ".." => {
                if path.pop().is_none() {
                    return Vec::new();
                }
            }
            "" => return Vec::new(),
            _ => path.push(p),
        }
    }
    let base = path.join("/");
    if base.ends_with(".ts") || base.ends_with(".tsx") {
        vec![base]
    } else if let Some(stem) = base
        .strip_suffix(".js")
        .or_else(|| base.strip_suffix(".jsx"))
    {
        vec![
            format!("{stem}.ts"),
            format!("{stem}.tsx"),
            format!("{stem}.d.ts"),
            base,
        ]
    } else {
        vec![
            base.clone(),
            format!("{base}.ts"),
            format!("{base}.tsx"),
            format!("{base}.d.ts"),
            format!("{base}.js"),
            format!("{base}.jsx"),
            format!("{base}/index.ts"),
            format!("{base}/index.tsx"),
            format!("{base}/index.d.ts"),
            format!("{base}/index.js"),
            format!("{base}/index.jsx"),
        ]
    }
}

pub(crate) fn structural(path: &str, n: Node<'_>, src: &str, s: &Snapshot) -> Vec<String> {
    if matches!(n.kind(), "import_statement" | "export_statement") {
        return specifier(n, src).map_or_else(Vec::new, |spec| candidates(path, spec, s));
    }
    Vec::new()
}
