use crate::extract::{
    language::{children, text, Declared},
    snapshot::Snapshot,
};
use std::collections::BTreeMap;
use tree_sitter::Node;

pub(crate) fn public(n: Node<'_>, src: &str) -> bool {
    children(n).any(|v| v.kind() == "visibility_modifier" && text(v, src) == "pub")
}

pub(crate) fn declared<'a>(n: Node<'a>, src: &str) -> Option<Declared<'a>> {
    if !matches!(
        n.kind(),
        "function_item"
            | "struct_item"
            | "enum_item"
            | "trait_item"
            | "impl_item"
            | "type_item"
            | "const_item"
            | "static_item"
            | "mod_item"
    ) {
        return None;
    }
    Some(Declared {
        name: n
            .child_by_field_name("name")
            .or_else(|| n.child_by_field_name("type"))?,
        exported: public(n, src),
        span: n,
    })
}

pub(crate) fn source_root(path: &str) -> Option<String> {
    if path.starts_with("src/") {
        Some("src/".into())
    } else {
        Some(format!("{}/src/", path.rsplit_once("/src/")?.0))
    }
}

pub(crate) fn candidates(dir: &str, name: &str, s: &Snapshot) -> Vec<String> {
    [format!("{dir}{name}.rs"), format!("{dir}{name}/mod.rs")]
        .into_iter()
        .filter(|p| s.contains_key(p))
        .collect()
}

pub(crate) fn structural(
    path: &str,
    n: Node<'_>,
    src: &str,
    s: &Snapshot,
    crate_roots: &BTreeMap<String, String>,
) -> Vec<String> {
    let (parent, file) = path
        .rsplit_once('/')
        .map_or(("", path), |(d, f)| (&path[..d.len() + 1], f));
    let module_dir = || {
        if matches!(file, "lib.rs" | "main.rs" | "mod.rs") {
            parent.to_owned()
        } else {
            format!("{parent}{}/", file.trim_end_matches(".rs"))
        }
    };
    if n.kind() == "mod_item" && n.child_by_field_name("body").is_none() {
        return n.child_by_field_name("name").map_or_else(Vec::new, |name| {
            candidates(&module_dir(), text(name, src), s)
        });
    }
    if !matches!(
        n.kind(),
        "use_declaration" | "scoped_identifier" | "scoped_type_identifier"
    ) {
        return Vec::new();
    }
    let source = text(n, src);
    let argument = source.strip_prefix("use ").unwrap_or(source);
    let name = argument.trim_start().trim_start_matches("::");
    let name = name
        .split(|c: char| !c.is_alphanumeric() && c != '_' && c != ':')
        .next()
        .unwrap_or("");
    let Some((head, tail)) = name.split_once("::") else {
        return Vec::new();
    };
    let root = match head {
        "crate" => source_root(path),
        "self" => Some(module_dir()),
        "super" => Some(parent.to_owned()),
        _ => crate_roots.get(head).cloned(),
    };
    let Some(root) = root else {
        return Vec::new();
    };
    let parts: Vec<_> = tail
        .split("::")
        .take_while(|part| !part.is_empty())
        .take(4)
        .collect();
    for depth in (1..=parts.len()).rev() {
        let found = candidates(&root, &parts[..depth].join("/"), s);
        if !found.is_empty() {
            return found;
        }
    }
    if crate_roots.contains_key(head) {
        return ["lib.rs", "main.rs"]
            .into_iter()
            .map(|f| format!("{root}{f}"))
            .find(|p| s.contains_key(p))
            .into_iter()
            .collect();
    }
    Vec::new()
}
