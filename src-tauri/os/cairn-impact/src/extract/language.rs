#[cfg(test)]
use crate::extract::diff::FileDiff;
use crate::extract::{cpp, go, python, rust, snapshot::Snapshot, typescript};
use serde::Serialize;
use std::collections::BTreeMap;
use tree_sitter::{Node, Parser, Tree};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Language {
    Rust,
    TypeScript,
    Tsx,
    Python,

    Cpp,
    Go,
}

impl Language {
    pub fn for_path(path: &str) -> Option<Self> {
        match path.rsplit_once('.')?.1 {
            "rs" => Some(Self::Rust),
            "ts" => Some(Self::TypeScript),
            "tsx" => Some(Self::Tsx),
            "py" | "pyi" => Some(Self::Python),
            "h" | "hh" | "hpp" | "hxx" | "c" | "cc" | "cpp" | "cxx" => Some(Self::Cpp),
            "go" => Some(Self::Go),
            _ => None,
        }
    }

    pub(crate) fn parse(self, source: &str) -> Option<Tree> {
        let grammar = match self {
            Self::Rust => tree_sitter_rust::LANGUAGE,
            Self::TypeScript => tree_sitter_typescript::LANGUAGE_TYPESCRIPT,
            Self::Tsx => tree_sitter_typescript::LANGUAGE_TSX,
            Self::Python => tree_sitter_python::LANGUAGE,
            Self::Cpp => tree_sitter_cpp::LANGUAGE,
            Self::Go => tree_sitter_go::LANGUAGE,
        };
        #[cfg(test)]
        tests::PARSES.with(|count| count.set(count.get() + 1));
        let mut parser = Parser::new();
        parser.set_language(&grammar.into()).ok()?;
        parser.parse(source, None)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
pub struct Declaration {
    pub name: String,
    pub kind: String,
    pub start_line: usize,
    pub end_line: usize,
    pub exported: bool,
    pub summary: String,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
pub struct StructuralEdge {
    pub from: String,
    pub to: String,
    pub kind: StructuralKind,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum StructuralKind {
    Module,
    Import,
}

pub(crate) fn children(node: Node<'_>) -> impl DoubleEndedIterator<Item = Node<'_>> {
    let mut cursor = node.walk();
    node.named_children(&mut cursor)
        .collect::<Vec<_>>()
        .into_iter()
}

pub(crate) fn nodes(root: Node<'_>) -> Vec<Node<'_>> {
    let mut out = Vec::new();
    let mut stack = vec![root];
    while let Some(n) = stack.pop() {
        out.push(n);
        stack.extend(children(n).rev());
    }
    out
}

pub(crate) fn text<'a>(node: Node<'_>, source: &'a str) -> &'a str {
    &source[node.byte_range()]
}

pub(crate) struct Declared<'a> {
    pub name: Node<'a>,
    pub exported: bool,
    pub span: Node<'a>,
}

impl Language {
    fn edges(
        self,
        path: &str,
        src: &str,
        snapshot: &Snapshot,
        crate_roots: &BTreeMap<String, String>,
        go_modules: &BTreeMap<String, String>,
    ) -> Vec<StructuralEdge> {
        let Some(tree) = self.parse(src) else {
            return Vec::new();
        };
        let mut edges = Vec::new();
        for n in nodes(tree.root_node()) {
            let targets = match self {
                Language::Rust => rust::structural(path, n, src, snapshot, crate_roots),
                Language::TypeScript | Language::Tsx => {
                    typescript::structural(path, n, src, snapshot)
                }
                Language::Python => python::structural(path, n, src, snapshot),
                Language::Cpp => cpp::structural(path, n, src, snapshot),
                Language::Go => go::structural(n, src, snapshot, go_modules),
            };
            edges.extend(
                targets
                    .into_iter()
                    .filter(|to| to != path)
                    .map(|to| StructuralEdge {
                        from: path.into(),
                        to,
                        kind: if n.kind() == "mod_item" {
                            StructuralKind::Module
                        } else {
                            StructuralKind::Import
                        },
                    }),
            );
        }
        edges.sort_unstable();
        edges.dedup();
        edges
    }

    fn declarations(&self, source: &str) -> Vec<Declaration> {
        let Some(tree) = self.parse(source) else {
            return Vec::new();
        };
        self.declarations_in(source, tree.root_node())
    }

    pub(crate) fn declarations_in(&self, source: &str, root: Node<'_>) -> Vec<Declaration> {
        self.declaration_nodes(source, root)
            .map(|(n, declared)| {
                let Declared {
                    name,
                    exported,
                    span,
                } = declared;
                let header_end = n
                    .child_by_field_name("body")
                    .map_or(n.end_byte(), |b| b.start_byte());
                let summary = source[span.start_byte()..header_end]
                    .split_whitespace()
                    .collect::<Vec<_>>()
                    .join(" ");
                Declaration {
                    name: text(name, source).into(),
                    kind: n.kind().into(),
                    start_line: span.start_position().row + 1,
                    end_line: span.end_position().row + 1
                        - usize::from(span.end_position().column == 0),
                    exported,
                    summary,
                }
            })
            .collect()
    }
    pub(crate) fn declaration_nodes<'tree, 'source>(
        self,
        source: &'source str,
        root: Node<'tree>,
    ) -> impl Iterator<Item = (Node<'tree>, Declared<'tree>)> + use<'tree, 'source> {
        nodes(root).into_iter().flat_map(move |n| {
            let declared = match self {
                Self::Rust => rust::declared(n, source).into_iter().collect(),
                Self::TypeScript | Self::Tsx => typescript::declared(n).into_iter().collect(),
                Self::Python => python::declared(n, source),
                Self::Cpp => cpp::declared(n, source),
                Self::Go => go::declared(n, source),
            };
            declared.into_iter().map(move |declared| (n, declared))
        })
    }
}

pub fn declarations(path: &str, source: &[u8]) -> Vec<Declaration> {
    Language::for_path(path)
        .zip(std::str::from_utf8(source).ok())
        .map_or_else(Vec::new, |(language, source)| language.declarations(source))
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize)]
#[cfg(test)]
pub struct ChangedDeclarations {
    pub before: Vec<Declaration>,
    pub after: Vec<Declaration>,
}

#[cfg(test)]
pub fn changed_declarations(
    file: &FileDiff,
    before: &Snapshot,
    after: &Snapshot,
) -> ChangedDeclarations {
    let mut old = Vec::new();
    let mut new = Vec::new();
    for h in &file.hunks {
        let (mut a, mut b) = (h.before.offset() + 1, h.after.offset() + 1);
        for (kind, _) in &h.lines {
            match kind {
                b'-' => old.push(a),
                b'+' => new.push(b),
                _ => {}
            }
            a += usize::from(*kind != b'+');
            b += usize::from(*kind != b'-');
        }
    }
    fn select(path: Option<&String>, snapshot: &Snapshot, lines: &[usize]) -> Vec<Declaration> {
        path.and_then(|p| snapshot.get(p).map(|s| declarations(p, s)))
            .unwrap_or_default()
            .into_iter()
            .filter(|d| {
                lines
                    .iter()
                    .any(|l| (d.start_line..=d.end_line).contains(l))
            })
            .collect()
    }
    ChangedDeclarations {
        before: select(file.before.as_ref(), before, &old),
        after: select(file.after.as_ref(), after, &new),
    }
}

#[cfg(test)]
pub fn structural_edges(snapshot: &Snapshot) -> Vec<StructuralEdge> {
    structural_edges_with_crates(snapshot, &BTreeMap::new())
}

#[cfg(test)]
pub fn structural_edges_with_crates(
    snapshot: &Snapshot,
    crate_roots: &BTreeMap<String, String>,
) -> Vec<StructuralEdge> {
    structural_edges_for(snapshot.keys().map(String::as_str), snapshot, crate_roots)
}

pub fn structural_edges_for<'a>(
    paths: impl IntoIterator<Item = &'a str>,
    snapshot: &Snapshot,
    crate_roots: &BTreeMap<String, String>,
) -> Vec<StructuralEdge> {
    let sources: BTreeMap<_, _> = paths
        .into_iter()
        .filter_map(|path| {
            let bytes = snapshot.get(path)?;
            let lang = Language::for_path(path)?;
            Some((path, (lang, std::str::from_utf8(bytes).ok()?)))
        })
        .collect();
    let go_modules = if sources.values().any(|(lang, _)| *lang == Language::Go) {
        go::snapshot_modules(snapshot)
    } else {
        BTreeMap::new()
    };

    sources
        .into_iter()
        .flat_map(|(path, (lang, src))| lang.edges(path, src, snapshot, crate_roots, &go_modules))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    thread_local! {
        pub(super) static PARSES: Cell<usize> = const { Cell::new(0) };
    }

    fn parses<T>(run: impl FnOnce() -> T) -> (T, usize) {
        let before = PARSES.get();
        let result = run();
        (result, PARSES.get() - before)
    }

    #[test]
    fn every_grammar_loads_in_the_parser_runtime() {
        for (lang, source) in [
            (Language::Rust, "fn f() {}\n"),
            (Language::TypeScript, "const x: number = 1;\n"),
            (Language::Tsx, "const x = <a href=\"b\" />;\n"),
            (Language::Python, "def f():\n    pass\n"),
            (Language::Cpp, "namespace n { int f(); }\n"),
            (Language::Go, "package p\nfunc f() {}\n"),
        ] {
            let tree = lang.parse(source).expect("incompatible grammar");
            assert!(!tree.root_node().has_error(), "{lang:?}");
        }
    }

    #[test]
    fn selected_edges_equal_the_filtered_full_extraction() {
        let snapshot: Snapshot = [
            (
                "a/src/lib.rs",
                "mod api;\nuse crate::api::f;\nuse b::item::g;\n",
            ),
            ("a/src/api.rs", "use super::lib;\npub fn f() { b::h(); }\n"),
            ("b/src/lib.rs", "pub mod item;\npub fn h() {}\n"),
            ("b/src/item.rs", "pub fn g() {}\n"),
            (
                "web/app.tsx",
                "import { x } from './x';\nexport { y } from './y';\n",
            ),
            (
                "web/x.ts",
                "import { y } from './y';\nimport { y as z } from './y';\n",
            ),
            ("web/y/index.ts", "export const y = 1;\n"),
            ("pkg/__init__.py", ""),
            ("pkg/m.py", "from . import n\nimport pkg.n\n"),
            ("pkg/n.py", "from .m import f\n"),
            ("include/api.hpp", "#include \"peer.h\"\n"),
            ("src/peer.h", ""),
            ("src/one.c", "#include \"peer.h\"\n"),
            ("src/two.cpp", "#include <api.hpp>\n#include \"peer.h\"\n"),
            ("svc/go.mod", "module example.com/svc\n"),
            (
                "svc/main.go",
                "package main\nimport \"example.com/svc/store\"\n",
            ),
            ("svc/store/one.go", "package store\n"),
            ("svc/store/two.go", "package store\n"),
        ]
        .into_iter()
        .map(|(path, source)| (path.to_owned(), source.as_bytes().to_vec()))
        .collect();
        let crate_roots = [("b".to_owned(), "b/src/".to_owned())].into();
        let full = structural_edges_with_crates(&snapshot, &crate_roots);
        let mut sorted = full.clone();
        sorted.sort_unstable();
        sorted.dedup();
        assert_eq!(full, sorted);
        for from in [
            "a/src/lib.rs",
            "a/src/api.rs",
            "web/app.tsx",
            "web/x.ts",
            "pkg/m.py",
            "src/one.c",
            "src/two.cpp",
            "svc/main.go",
        ] {
            assert!(full.iter().any(|edge| edge.from == from), "{from}");
        }

        let singles = snapshot.keys().map(|path| vec![path.as_str()]);
        let mixed = vec![
            "web/x.ts",
            "svc/main.go",
            "missing.rs",
            "pkg/m.py",
            "a/src/lib.rs",
            "src/two.cpp",
            "web/x.ts",
        ];
        for paths in singles.chain([Vec::new(), mixed]) {
            let expected: Vec<_> = full
                .iter()
                .filter(|edge| paths.contains(&edge.from.as_str()))
                .cloned()
                .collect();
            let actual = structural_edges_for(paths.iter().copied(), &snapshot, &crate_roots);
            assert_eq!(actual, expected, "{paths:?}");
        }
    }

    #[test]
    fn unselected_files_are_targets_but_are_not_parsed() {
        let mut snapshot: Snapshot = [
            ("use.ts", "import './bytes';\nimport './broken';\n"),
            ("broken.ts", "import { from './use'; }}}"),
            ("other.rs", "mod missing;\n"),
        ]
        .into_iter()
        .map(|(path, source)| (path.to_owned(), source.as_bytes().to_vec()))
        .collect();
        snapshot.insert("bytes.ts".into(), vec![0xff, 0xfe]);
        let (edges, count) =
            parses(|| structural_edges_for(["use.ts", "use.ts"], &snapshot, &BTreeMap::new()));
        let targets: Vec<_> = edges.iter().map(|edge| edge.to.as_str()).collect();
        assert_eq!(targets, ["broken.ts", "bytes.ts"]);
        assert_eq!(count, 1);
        assert_eq!(parses(|| structural_edges(&snapshot)).1, 3);
    }
}
