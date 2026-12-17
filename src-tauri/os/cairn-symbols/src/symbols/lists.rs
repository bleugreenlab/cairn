use std::ops::Range;

use ast_grep_language::SupportLang;

use super::engine::{parse, SymbolNode};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ListKind {
    Array,
    TokenTree,
    UseList,
    Items,
}

impl ListKind {
    pub fn comma_separated(self) -> bool {
        !matches!(self, Self::Items)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListElement {
    pub span: Range<usize>,
    pub body: Range<usize>,
    pub trailing: Option<Range<usize>>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RustList {
    pub kind: ListKind,
    pub open: Option<usize>,
    pub content: Range<usize>,
    pub elements: Vec<ListElement>,
    pub trailing_comma: bool,
    pub tail: Option<Range<usize>>,
}

pub fn rust_lists(src: &str) -> Option<Vec<RustList>> {
    let ast = parse(src, SupportLang::Rust);
    let root = ast.root();
    if root.dfs().any(|node| node.is_error() || node.is_missing()) {
        return None;
    }
    let mut lists = Vec::new();
    for node in root.dfs() {
        match node.kind().as_ref() {
            "source_file" => {
                let children: Vec<SymbolNode<'_>> = node.children().collect();
                lists.extend(declaration_runs(src, &children));
            }
            "declaration_list" => {
                if let Some((_, children)) = delimited(&node) {
                    lists.extend(declaration_runs(src, &children));
                }
            }
            "array_expression" => lists.extend(comma_list(src, &node, ListKind::Array)),
            "token_tree" => lists.extend(comma_list(src, &node, ListKind::TokenTree)),
            "use_list" => lists.extend(comma_list(src, &node, ListKind::UseList)),
            _ => {}
        }
    }
    Some(lists)
}

fn delimited<'r>(node: &SymbolNode<'r>) -> Option<(usize, Vec<SymbolNode<'r>>)> {
    let children: Vec<SymbolNode<'r>> = node.children().collect();
    let (first, last) = (children.first()?, children.last()?);
    let paired = matches!(
        (first.kind().as_ref(), last.kind().as_ref()),
        ("[", "]") | ("(", ")") | ("{", "}")
    );
    if !paired || children.len() < 2 {
        return None;
    }
    let open = first.range().start;
    Some((open, children[1..children.len() - 1].to_vec()))
}

fn is_comment(node: &SymbolNode<'_>) -> bool {
    matches!(node.kind().as_ref(), "line_comment" | "block_comment")
}

fn range_of(src: &str, node: &SymbolNode<'_>) -> Range<usize> {
    let range = node.range();
    if !is_comment(node) {
        return range;
    }
    let trimmed = src[range.clone()].trim_end_matches(['\n', '\r']).len();
    range.start..range.start + trimmed
}

fn is_inner_doc(src: &str, node: &SymbolNode<'_>) -> bool {
    let text = &src[node.range()];
    text.starts_with("//!") || text.starts_with("/*!")
}

fn same_line(src: &str, from: usize, to: usize) -> bool {
    !src[from..to].contains('\n')
}

fn comma_list(src: &str, node: &SymbolNode<'_>, kind: ListKind) -> Option<RustList> {
    let (open, children) = delimited(node)?;
    if children.iter().any(|child| child.kind() == ";") {
        return None;
    }
    let content = open + 1..node.range().end - 1;
    let mut elements = Vec::new();
    let mut leading: Option<usize> = None;
    let mut body: Option<Range<usize>> = None;
    let mut trailing_comma = false;
    let mut iter = children.iter().peekable();
    while let Some(child) = iter.next() {
        let range = range_of(src, child);
        if child.kind() == "," {
            let body = body.take()?;
            let trailing = match iter.peek() {
                Some(next) if is_comment(next) && same_line(src, range.end, next.range().start) => {
                    let comment = range_of(src, next);
                    iter.next();
                    Some(comment)
                }
                _ => None,
            };
            elements.push(ListElement {
                span: leading.take().unwrap_or(body.start)..body.end,
                body,
                trailing,
            });
            trailing_comma = true;
        } else if is_comment(child) {
            match body.as_mut() {
                None => {
                    leading.get_or_insert(range.start);
                }
                Some(current) => current.end = range.end,
            }
        } else {
            trailing_comma = false;
            match body.as_mut() {
                None => body = Some(range),
                Some(current) => current.end = range.end,
            }
        }
    }
    if let Some(body) = body {
        elements.push(ListElement {
            span: leading.take().unwrap_or(body.start)..body.end,
            body,
            trailing: None,
        });
        trailing_comma = false;
    }
    let tail = leading.map(|start| {
        let end = children
            .iter()
            .map(|child| range_of(src, child).end)
            .max()
            .unwrap_or(start);
        start..end
    });
    Some(RustList {
        kind,
        open: Some(open),
        content,
        elements,
        trailing_comma,
        tail,
    })
}

fn is_declaration(node: &SymbolNode<'_>) -> bool {
    match node.kind().as_ref() {
        "use_declaration" | "extern_crate_declaration" => true,
        "mod_item" => !node
            .children()
            .any(|child| child.kind() == "declaration_list"),
        _ => false,
    }
}

fn close_run(run: &mut Vec<ListElement>, runs: &mut Vec<RustList>) {
    if let (Some(first), Some(last)) = (run.first(), run.last()) {
        let content = first.span.start..last.span.end;
        runs.push(RustList {
            kind: ListKind::Items,
            open: None,
            content,
            elements: std::mem::take(run),
            trailing_comma: false,
            tail: None,
        });
    }
}

fn declaration_runs(src: &str, children: &[SymbolNode<'_>]) -> Vec<RustList> {
    let mut runs = Vec::new();
    let mut run: Vec<ListElement> = Vec::new();
    let mut leading: Option<usize> = None;
    for child in children {
        let range = range_of(src, child);
        if is_comment(child) && !is_inner_doc(src, child) {
            match run.last_mut() {
                Some(previous)
                    if leading.is_none() && same_line(src, previous.span.end, range.start) =>
                {
                    previous.span.end = range.end;
                }
                _ => {
                    leading.get_or_insert(range.start);
                }
            }
        } else if child.kind() == "attribute_item" {
            leading.get_or_insert(range.start);
        } else if is_declaration(child) {
            run.push(ListElement {
                span: leading.take().unwrap_or(range.start)..range.end,
                body: range,
                trailing: None,
            });
        } else {
            leading = None;
            close_run(&mut run, &mut runs);
        }
    }
    close_run(&mut run, &mut runs);
    runs
}

#[cfg(test)]
mod tests {
    use super::*;

    fn texts<'a>(src: &'a str, list: &RustList) -> Vec<&'a str> {
        list.elements
            .iter()
            .map(|element| &src[element.span.clone()])
            .collect()
    }

    #[test]
    fn an_array_lists_its_elements_with_their_comments() {
        let src = "fn f() {\n    pin(&[\n        \"a\",\n        // why b\n        \"b\", // note\n    ]);\n}\n";
        let lists = rust_lists(src).unwrap();
        let array = lists
            .iter()
            .find(|list| list.kind == ListKind::Array)
            .unwrap();
        assert_eq!(texts(src, array), vec!["\"a\"", "// why b\n        \"b\""]);
        assert_eq!(&src[array.elements[1].body.clone()], "\"b\"");
        assert_eq!(
            array.elements[1].trailing.clone().map(|range| &src[range]),
            Some("// note")
        );
        assert!(array.trailing_comma);
        assert_eq!(&src[array.open.unwrap()..array.open.unwrap() + 1], "[");
    }

    #[test]
    fn a_macro_composer_is_a_comma_list_and_a_rules_body_is_not() {
        let src = "macro_rules! lineage {\n    () => {\n        &[\n            a!(),\n            // tail\n            b!(),\n        ]\n    };\n}\n";
        let lists = rust_lists(src).unwrap();
        let composer = lists
            .iter()
            .filter(|list| list.kind == ListKind::TokenTree)
            .find(|list| list.elements.len() == 2)
            .expect("the composer's bracketed token tree is a list");
        assert_eq!(
            texts(src, composer),
            vec!["a!()", "// tail\n            b!()"]
        );
        assert!(lists
            .iter()
            .filter(|list| list.kind == ListKind::TokenTree)
            .all(|list| !src[list.content.clone()].contains("=>")));
    }

    #[test]
    fn declaration_runs_attach_comments_and_end_at_any_other_item() {
        let src = "//! crate docs\n\n/// first\n#[cfg(test)]\nmod a;\nmod b; // trailing\nuse c::d;\n\n// a section header\nfn c() {}\nmod inline { fn x() {} }\nmod e;\n";
        let lists = rust_lists(src).unwrap();
        let runs: Vec<Vec<&str>> = lists
            .iter()
            .filter(|list| list.kind == ListKind::Items)
            .map(|list| texts(src, list))
            .collect();
        assert_eq!(
            runs,
            vec![
                vec![
                    "/// first\n#[cfg(test)]\nmod a;",
                    "mod b; // trailing",
                    "use c::d;"
                ],
                vec!["mod e;"],
            ]
        );
        assert!(lists
            .iter()
            .filter(|list| list.kind == ListKind::Items)
            .all(|list| list.open.is_none()));
    }

    #[test]
    fn functions_and_impl_bodies_are_never_lists() {
        let src = "fn a() {}\nfn b() {}\nimpl S {\n    fn c() {}\n    fn d() {}\n}\n";
        assert!(rust_lists(src)
            .unwrap()
            .iter()
            .all(|list| list.kind != ListKind::Items));
    }

    #[test]
    fn a_repeat_array_and_an_unparseable_file_are_not_lists() {
        let lists = rust_lists("fn f() { let _ = [0u8; 4]; }\n").unwrap();
        assert!(lists.iter().all(|list| list.kind != ListKind::Array));
        assert_eq!(rust_lists("fn f() { [1, 2]] }\n"), None);
    }

    #[test]
    fn a_use_list_and_a_module_body_run_are_lists() {
        let src = "use a::{b, c};\nmod m {\n    use x;\n\n    use y;\n\n    fn f() {}\n}\n";
        let lists = rust_lists(src).unwrap();
        let uses = lists
            .iter()
            .find(|list| list.kind == ListKind::UseList)
            .unwrap();
        assert_eq!(texts(src, uses), vec!["b", "c"]);
        assert!(!uses.trailing_comma);
        let body = lists
            .iter()
            .find(|list| {
                list.kind == ListKind::Items && src[list.content.clone()].contains("use x")
            })
            .unwrap();
        assert_eq!(texts(src, body), vec!["use x;", "use y;"]);
    }
}
