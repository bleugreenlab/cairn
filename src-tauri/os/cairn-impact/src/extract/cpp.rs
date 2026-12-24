use crate::extract::{
    language::{children, text, Declared},
    paths,
    snapshot::Snapshot,
};
use tree_sitter::Node;

pub(crate) fn candidates(importer: &str, include: &str) -> Vec<String> {
    let include = paths::normalize(include);
    if include.is_empty() {
        return Vec::new();
    }
    vec![
        paths::normalize(&paths::join(paths::parent(importer), &include)),
        format!("include/{include}"),
        format!("src/{include}"),
        include,
    ]
}

pub(crate) fn structural(path: &str, n: Node<'_>, src: &str, s: &Snapshot) -> Vec<String> {
    let Some(include) = (n.kind() == "preproc_include")
        .then(|| n.child_by_field_name("path"))
        .flatten()
        .filter(|p| matches!(p.kind(), "string_literal" | "system_lib_string"))
    else {
        return Vec::new();
    };
    let include = text(include, src).trim_matches(['"', '<', '>']);
    candidates(path, include)
        .into_iter()
        .filter(|p| s.contains_key(p))
        .collect()
}

fn function_name(n: Node<'_>) -> Option<Node<'_>> {
    let mut at = n.child_by_field_name("declarator")?;
    let mut function = false;
    loop {
        function |= at.kind() == "function_declarator";
        let next = match at.kind() {
            "qualified_identifier" => at.child_by_field_name("name"),
            "reference_declarator" | "parenthesized_declarator" => children(at).last(),
            _ => at.child_by_field_name("declarator"),
        };
        match next {
            Some(next) => at = next,
            None => return function.then_some(at),
        }
    }
}

pub(crate) fn declared<'a>(n: Node<'a>, src: &str) -> Vec<Declared<'a>> {
    let parent = n.parent();
    let name = match n.kind() {
        "function_definition" => function_name(n),
        "declaration" | "field_declaration"
            if parent.is_none_or(|p| p.kind() != "compound_statement") =>
        {
            function_name(n)
        }
        "class_specifier" | "struct_specifier" | "union_specifier" | "enum_specifier"
            if n.child_by_field_name("body").is_some() =>
        {
            n.child_by_field_name("name")
        }
        "alias_declaration" | "preproc_function_def" => n.child_by_field_name("name"),
        "type_definition" => n
            .child_by_field_name("declarator")
            .filter(|d| d.kind() == "type_identifier"),
        _ => None,
    };
    let Some(name) = name else {
        return Vec::new();
    };
    let mut internal = parent.is_none_or(|p| p.kind() != "field_declaration_list")
        && children(n).any(|c| c.kind() == "storage_class_specifier" && text(c, src) == "static");
    let mut scope = parent;
    while let Some(p) = scope {
        internal |= p.kind() == "compound_statement"
            || p.kind() == "namespace_definition" && p.child_by_field_name("name").is_none();
        scope = p.parent();
    }
    vec![Declared {
        name,
        exported: !internal,
        span: parent
            .filter(|p| p.kind() == "template_declaration")
            .unwrap_or(n),
    }]
}
