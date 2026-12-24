use crate::extract::{
    language::{text, Declared},
    paths,
    snapshot::Snapshot,
};
use tree_sitter::Node;

fn is_identifier(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

pub(crate) fn candidates(importer: &str, module: &str, names: &[&str]) -> Vec<String> {
    let relative = module.trim_start_matches('.');
    let dots = module.len() - relative.len();
    let suffix = relative.replace('.', "/");
    let bases = if dots > 0 {
        let mut dir = paths::parent(importer);
        for _ in 1..dots {
            dir = paths::parent(dir);
        }
        vec![paths::join(dir, &suffix)]
    } else {
        vec![suffix.clone(), format!("src/{suffix}")]
    };
    let mut out = Vec::new();
    for base in bases {
        out.push(paths::normalize(&format!("{base}.py")));
        out.push(paths::normalize(&format!("{base}/__init__.py")));
        for name in names.iter().filter(|name| is_identifier(name)) {
            out.push(paths::normalize(&format!("{base}/{name}.py")));
            out.push(paths::normalize(&format!("{base}/{name}/__init__.py")));
        }
    }
    out
}

fn imported_names<'a>(n: Node<'_>, src: &'a str) -> Vec<&'a str> {
    let mut cursor = n.walk();
    n.children_by_field_name("name", &mut cursor)
        .map(|name| {
            let name = if name.kind() == "aliased_import" {
                name.child_by_field_name("name").unwrap_or(name)
            } else {
                name
            };
            text(name, src)
        })
        .collect()
}

pub(crate) fn structural(path: &str, n: Node<'_>, src: &str, s: &Snapshot) -> Vec<String> {
    let targets = match n.kind() {
        "import_from_statement" => {
            let Some(module) = n.child_by_field_name("module_name") else {
                return Vec::new();
            };
            candidates(path, text(module, src), &imported_names(n, src))
        }
        "import_statement" => imported_names(n, src)
            .into_iter()
            .flat_map(|module| candidates(path, module, &[]))
            .collect(),
        _ => return Vec::new(),
    };
    targets.into_iter().filter(|p| s.contains_key(p)).collect()
}

pub(crate) fn declared<'a>(n: Node<'a>, src: &str) -> Vec<Declared<'a>> {
    let (name, span) = match n.kind() {
        "function_definition" | "class_definition" => (
            n.child_by_field_name("name"),
            n.parent()
                .filter(|p| p.kind() == "decorated_definition")
                .unwrap_or(n),
        ),
        "assignment" => {
            let statement = n.parent();
            if !statement
                .and_then(|p| p.parent())
                .is_some_and(|p| p.kind() == "module")
            {
                return Vec::new();
            }
            (
                n.child_by_field_name("left")
                    .filter(|left| left.kind() == "identifier"),
                n,
            )
        }
        _ => return Vec::new(),
    };
    let Some(name) = name else {
        return Vec::new();
    };
    let mut scope = n.parent();
    let mut local = false;
    while let Some(p) = scope {
        local |= p.kind() == "function_definition";
        scope = p.parent();
    }
    vec![Declared {
        name,
        exported: !local && !text(name, src).starts_with('_'),
        span,
    }]
}

#[cfg(test)]
mod tests {
    use super::candidates;

    #[test]
    fn relative_modules_climb_one_package_per_extra_dot() {
        assert_eq!(
            candidates("pkg/sub/a.py", "..base", &["Thing", "*"]),
            [
                "pkg/base.py",
                "pkg/base/__init__.py",
                "pkg/base/Thing.py",
                "pkg/base/Thing/__init__.py"
            ]
        );
        assert_eq!(
            candidates("pkg/a.py", ".", &[]),
            ["pkg.py", "pkg/__init__.py"]
        );
    }
}
