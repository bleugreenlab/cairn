use crate::extract::{
    language::{text, Declared},
    paths,
    snapshot::Snapshot,
};
use std::collections::BTreeMap;
use tree_sitter::Node;

pub(crate) fn modules<'a>(
    files: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> BTreeMap<String, String> {
    files
        .into_iter()
        .filter(|(path, _)| paths::name(path) == "go.mod")
        .filter_map(|(path, source)| {
            let module = source.lines().find_map(|line| {
                let mut words = line.split_whitespace();
                (words.next() == Some("module")).then(|| words.next())?
            })?;
            Some((
                module.trim_end_matches('/').to_owned(),
                paths::parent(path).to_owned(),
            ))
        })
        .collect()
}

pub(crate) fn snapshot_modules(s: &Snapshot) -> BTreeMap<String, String> {
    modules(
        s.iter()
            .filter(|(path, _)| paths::name(path) == "go.mod")
            .filter_map(|(path, bytes)| Some((path.as_str(), std::str::from_utf8(bytes).ok()?))),
    )
}

pub(crate) fn package_dirs(import: &str, modules: &BTreeMap<String, String>) -> Vec<String> {
    modules
        .iter()
        .filter_map(|(module, dir)| {
            let rest = import.strip_prefix(module.as_str())?;
            (rest.is_empty() || rest.starts_with('/'))
                .then(|| paths::normalize(&paths::join(dir, rest.trim_start_matches('/'))))
        })
        .collect()
}

pub(crate) fn structural(
    n: Node<'_>,
    src: &str,
    s: &Snapshot,
    modules: &BTreeMap<String, String>,
) -> Vec<String> {
    let Some(import) = (n.kind() == "import_spec")
        .then(|| n.child_by_field_name("path"))
        .flatten()
    else {
        return Vec::new();
    };
    let import = text(import, src).trim_matches(['"', '`']);
    let mut out = Vec::new();
    for dir in package_dirs(import, modules) {
        let prefix = if dir.is_empty() {
            dir
        } else {
            format!("{dir}/")
        };
        out.extend(
            s.range(prefix.clone()..)
                .map(|(path, _)| path)
                .take_while(|path| path.starts_with(&prefix))
                .filter(|path| {
                    !path[prefix.len()..].contains('/')
                        && path.ends_with(".go")
                        && !path.ends_with("_test.go")
                })
                .cloned(),
        );
    }
    out
}

pub(crate) fn declared<'a>(n: Node<'a>, src: &str) -> Vec<Declared<'a>> {
    if !matches!(
        n.kind(),
        "function_declaration"
            | "method_declaration"
            | "type_spec"
            | "type_alias"
            | "const_spec"
            | "var_spec"
    ) {
        return Vec::new();
    }
    let mut scope = n.parent();
    while let Some(p) = scope {
        if p.kind() == "block" {
            return Vec::new();
        }
        scope = p.parent();
    }
    let span = n
        .parent()
        .filter(|p| {
            p.kind().ends_with("_declaration") && p.child(1).is_some_and(|c| c.kind() != "(")
        })
        .unwrap_or(n);
    let mut cursor = n.walk();
    n.children_by_field_name("name", &mut cursor)
        .filter(Node::is_named)
        .map(|name| Declared {
            name,
            exported: text(name, src).starts_with(char::is_uppercase),
            span,
        })
        .collect()
}
