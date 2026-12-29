use std::borrow::Cow;
use std::collections::BTreeMap;
use std::path::Path;

use ast_grep_language::SupportLang;
use ast_grep_outline::model::{
    EntryRole, OutlineEntry, OutlineItem, OutlineMember, SourcePosition, SourceRange, SymbolType,
};

use super::engine::{first_line, lang_for_path, parse, SymbolNode};
use super::nav::{declaration_name, root_declarations};
use super::render::Rendered;
use super::walk::{build_globset, read_text, relative, source_files, SourceAccess};

pub fn outline(
    root: &Path,
    target: &Path,
    glob: Option<&str>,
    access: &dyn SourceAccess,
) -> Rendered {
    if target.is_file() {
        let display = relative(root, target).to_string_lossy().into_owned();
        return match outline_file(target, access) {
            Some(rows) => single_file_outline(rows),
            None => Rendered::message(format!(
                "no bundled grammar for {display} — outline needs a known file type"
            )),
        };
    }
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(err) => return Rendered::message(err),
        },
        None => None,
    };
    let mut blocks = Vec::new();
    for (path, _lang) in source_files(root, target, globset.as_ref(), access) {
        let display = relative(root, &path).to_string_lossy().into_owned();
        if let Some(rendered) = outline_file(&path, access) {
            if !rendered.is_empty() {
                blocks.push((display, rendered));
            }
        }
    }
    multi_file_outline(blocks)
}

fn single_file_outline(rows: String) -> Rendered {
    let entries = rows.lines().filter(|line| !line.is_empty()).count();
    Rendered::counted(rows, entries, 0)
}

fn multi_file_outline(blocks: Vec<(String, String)>) -> Rendered {
    if blocks.is_empty() {
        return Rendered::message("no outline entries");
    }
    let files = blocks.len();
    let entries: usize = blocks
        .iter()
        .map(|(_, rows)| rows.lines().filter(|line| !line.is_empty()).count())
        .sum();
    let body = blocks
        .iter()
        .map(|(path, rows)| format!("{path}\n{rows}"))
        .collect::<Vec<_>>()
        .join("\n\n");
    Rendered::counted(body, entries, files)
}

pub fn outline_texts(files: &[(String, String)], glob: Option<&str>) -> Rendered {
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(error) => return Rendered::message(error),
        },
        None => None,
    };
    let mut blocks = Vec::new();
    for (path, src) in files {
        let path_ref = Path::new(path);
        if !super::walk::matches_glob(globset.as_ref(), path_ref) {
            continue;
        }
        let rendered = outline_text(src, lang_for_path(path_ref));
        if !rendered.is_empty() {
            blocks.push((path.clone(), rendered));
        }
    }
    multi_file_outline(blocks)
}

fn outline_file(path: &Path, access: &dyn SourceAccess) -> Option<String> {
    let lang = lang_for_path(path)?;
    let src = read_text(access, path).ok()?;
    Some(outline_text(&src, Some(lang)))
}

pub fn outline_text(src: &str, lang: Option<SupportLang>) -> String {
    match lang {
        Some(lang) => render_items(&extract_items(src, lang)),
        None => String::new(),
    }
}

pub fn outline_text_rendered(src: &str, lang: Option<SupportLang>) -> Rendered {
    single_file_outline(outline_text(src, lang))
}

#[derive(Debug, PartialEq, Eq)]
pub struct OutlineSymbol {
    pub name: String,
    pub start_line: usize,
    pub end_line: usize,
}

pub fn outline_symbols(src: &str, lang: SupportLang) -> Vec<OutlineSymbol> {
    let ast = parse(src, lang);
    let root = ast.root();
    let mut symbols = BTreeMap::new();
    let mut add = |name: String, start: usize, end: usize| {
        if !name.is_empty() {
            symbols.entry((start + 1, name)).or_insert(end + 1);
        }
    };
    for item in items_in(&root, lang) {
        let members = item.members.into_iter().map(|member| member.entry);
        for entry in std::iter::once(item.entry).chain(members) {
            add(
                entry.name.into_owned(),
                entry.range.start.line,
                entry.range.end.line,
            );
        }
    }
    for (name, node) in root_declarations(&root, lang) {
        add(name, node.start_pos().line(), node.end_pos().line());
    }
    symbols
        .into_iter()
        .map(|((start_line, name), end_line)| OutlineSymbol {
            name,
            start_line,
            end_line,
        })
        .collect()
}

fn extract_items(src: &str, lang: SupportLang) -> Vec<OutlineItem<'static>> {
    items_in(&parse(src, lang).root(), lang)
}

fn items_in(root: &SymbolNode, lang: SupportLang) -> Vec<OutlineItem<'static>> {
    let mut items = Vec::new();
    for child in root.children() {
        let node = unwrap_decl(&child);
        let Some(symbol_type) = item_symbol_type(node.kind().as_ref()) else {
            continue;
        };
        let exported = is_exported(&child) || is_exported(&node);
        items.push(build_item(&node, lang, symbol_type, exported));
    }
    items
}

fn unwrap_decl<'r>(node: &SymbolNode<'r>) -> SymbolNode<'r> {
    if matches!(
        node.kind().as_ref(),
        "export_statement" | "decorated_definition"
    ) {
        if let Some(inner) = node
            .children()
            .find(|c| item_symbol_type(c.kind().as_ref()).is_some())
        {
            return inner;
        }
    }
    node.clone()
}

fn build_item(
    node: &SymbolNode,
    lang: SupportLang,
    symbol_type: SymbolType,
    exported: bool,
) -> OutlineItem<'static> {
    let members = member_list(node)
        .map(|list| {
            list.children()
                .filter_map(|child| build_member(&child, lang))
                .collect()
        })
        .unwrap_or_default();
    OutlineItem {
        entry: entry(node, lang, EntryRole::Item, symbol_type),
        is_import: false,
        is_exported: exported,
        members,
    }
}

fn build_member(node: &SymbolNode, lang: SupportLang) -> Option<OutlineMember<'static>> {
    let symbol_type = member_symbol_type(node.kind().as_ref())?;
    Some(OutlineMember {
        entry: entry(node, lang, EntryRole::Member, symbol_type),
        is_public: is_public(node),
    })
}

fn entry(
    node: &SymbolNode,
    lang: SupportLang,
    role: EntryRole,
    symbol_type: SymbolType,
) -> OutlineEntry<'static> {
    OutlineEntry {
        role,
        symbol_type,
        name: Cow::Owned(declaration_name(node, lang).unwrap_or_default()),
        range: source_range(node),
        signature: Cow::Owned(first_line(&node.text())),
        ast_kind: Cow::Owned(node.kind().into_owned()),
    }
}

fn source_range(node: &SymbolNode) -> SourceRange {
    let start = node.start_pos();
    let end = node.end_pos();
    SourceRange {
        byte_offset: node.range(),
        start: SourcePosition {
            line: start.line(),
            column: start.column(node),
        },
        end: SourcePosition {
            line: end.line(),
            column: end.column(node),
        },
    }
}

pub(crate) fn is_outline_declaration(kind: &str) -> bool {
    item_symbol_type(kind).is_some() || member_symbol_type(kind).is_some()
}

fn member_list<'r>(node: &SymbolNode<'r>) -> Option<SymbolNode<'r>> {
    node.children()
        .find(|child| MEMBER_LIST_KINDS.contains(&child.kind().as_ref()))
        .or_else(|| {
            node.field("body")
                .filter(|body| MEMBER_LIST_KINDS.contains(&body.kind().as_ref()))
        })
}

const MEMBER_LIST_KINDS: &[&str] = &[
    "field_declaration_list",
    "enum_variant_list",
    "declaration_list",
    "class_body",
    "interface_body",
    "object_type",
    "enum_body",
    "block",
    "interface_type",
];

fn item_symbol_type(kind: &str) -> Option<SymbolType> {
    Some(match kind {
        "function_item"
        | "function_signature_item"
        | "function_declaration"
        | "generator_function_declaration"
        | "function_definition" => SymbolType::Function,
        "method_declaration" => SymbolType::Method,
        "struct_item" | "union_item" => SymbolType::Struct,
        "enum_item" | "enum_declaration" => SymbolType::Enum,
        "trait_item" | "interface_declaration" => SymbolType::Interface,
        "class_declaration" | "abstract_class_declaration" | "class_definition" => {
            SymbolType::Class
        }
        "impl_item" => SymbolType::Class,
        "type_item" | "type_alias_declaration" | "type_declaration" => SymbolType::Interface,
        "const_item" | "static_item" => SymbolType::Constant,
        "mod_item" => SymbolType::Module,
        "macro_definition" => SymbolType::Function,
        _ => return None,
    })
}

fn member_symbol_type(kind: &str) -> Option<SymbolType> {
    Some(match kind {
        "function_item" | "function_signature_item" | "function_definition" => SymbolType::Method,
        "method_definition" | "method_signature" | "method_elem" => SymbolType::Method,
        "field_declaration"
        | "public_field_definition"
        | "field_definition"
        | "property_signature" => SymbolType::Field,
        "enum_variant" | "enum_member" => SymbolType::EnumMember,
        "const_item" => SymbolType::Constant,
        _ => return None,
    })
}

fn is_exported(node: &SymbolNode) -> bool {
    let line = first_line(&node.text());
    line.starts_with("pub") || line.starts_with("export")
}

fn is_public(node: &SymbolNode) -> bool {
    let line = first_line(&node.text());
    if line.starts_with("private") || line.starts_with("protected") {
        return false;
    }
    if line.starts_with("pub") {
        return true;
    }
    !matches!(
        node.kind().as_ref(),
        "function_item" | "function_signature_item" | "field_declaration" | "const_item"
    )
}

fn render_items(items: &[OutlineItem]) -> String {
    let mut lines = Vec::new();
    for item in items {
        lines.push(render_entry(
            &item.entry,
            item.is_exported,
            item.is_import,
            0,
        ));
        for member in &item.members {
            lines.push(render_entry(&member.entry, member.is_public, false, 1));
        }
    }
    lines.join("\n")
}

fn render_entry(entry: &OutlineEntry, flagged: bool, is_import: bool, depth: usize) -> String {
    let indent = "  ".repeat(depth);
    let line = entry.range.start.line + 1;
    let mut tags = vec![symbol_type_label(entry.symbol_type).to_string()];
    if is_import {
        tags.push("import".to_string());
    }
    if flagged {
        tags.push(if depth == 0 { "exported" } else { "pub" }.to_string());
    }
    format!("{line}:{indent}{}  [{}]", entry.signature, tags.join(" "))
}

fn symbol_type_label(symbol_type: SymbolType) -> &'static str {
    match symbol_type {
        SymbolType::Function => "function",
        SymbolType::Method => "method",
        SymbolType::Struct => "struct",
        SymbolType::Enum => "enum",
        SymbolType::EnumMember => "variant",
        SymbolType::Interface => "interface",
        SymbolType::Class => "class",
        SymbolType::Field => "field",
        SymbolType::Property => "property",
        SymbolType::Constant => "constant",
        SymbolType::Module => "module",
        SymbolType::TypeParameter => "type",
        _ => "symbol",
    }
}

#[cfg(test)]
mod tests {
    use super::super::walk::Unguarded;
    use super::*;

    #[test]
    fn symbol_lookup_additions_do_not_change_archived_outline_rows() {
        assert_eq!(
            outline_text(
                "package example\ntype Client struct {\n}\n",
                Some(SupportLang::Go)
            ),
            "2:type Client struct {  [interface]"
        );
        assert_eq!(
            outline_text(
                "export const useFoo = () => 1;\nfunction alpha() {}\n",
                Some(SupportLang::TypeScript)
            ),
            "2:function alpha() {}  [function]"
        );
    }

    #[test]
    fn symbols_name_outline_entries_and_root_declarations() {
        for (lang, src, expected) in [
            (
                SupportLang::TypeScript,
                "export const useFoo = () => {\n  const now = 1;\n};\nconst limit = 3;\nclass A {\n  go() {}\n}\n",
                &[
                    ("useFoo", 1, 3),
                    ("limit", 4, 4),
                    ("A", 5, 7),
                    ("go", 6, 6),
                ][..],
            ),
            (
                SupportLang::Go,
                "package p\ntype Client struct {\n}\nfunc (c *Client) Fetch() {}\n",
                &[("Client", 2, 3), ("Fetch", 4, 4)][..],
            ),
            (
                SupportLang::Cpp,
                "Widget build() { return Widget(); }\n",
                &[("build", 1, 1)][..],
            ),
        ] {
            let found: Vec<_> = outline_symbols(src, lang)
                .into_iter()
                .map(|symbol| (symbol.name, symbol.start_line, symbol.end_line))
                .collect();
            let expected: Vec<_> = expected
                .iter()
                .map(|&(name, start, end)| (name.to_string(), start, end))
                .collect();
            assert_eq!(found, expected, "{lang:?}");
        }
    }

    #[test]
    fn extracts_rust_items_and_members() {
        let src = "pub fn alpha() {}\n\npub struct Bar {\n    x: u32,\n    pub y: i32,\n}\n";
        let items = extract_items(src, SupportLang::Rust);
        assert_eq!(items.len(), 2);
        assert_eq!(items[0].entry.name, "alpha");
        assert!(items[0].is_exported);
        assert_eq!(items[1].entry.name, "Bar");
        assert_eq!(items[1].members.len(), 2);
        assert_eq!(items[1].members[0].entry.name, "x");
        assert!(!items[1].members[0].is_public);
        assert!(items[1].members[1].is_public);
    }

    #[test]
    fn extracts_rust_impl_methods() {
        let src = "struct Foo;\nimpl Foo {\n    pub fn go(&self) {}\n    fn hidden(&self) {}\n}\n";
        let items = extract_items(src, SupportLang::Rust);
        let impl_item = items
            .iter()
            .find(|i| i.entry.ast_kind == "impl_item")
            .unwrap();
        assert_eq!(impl_item.entry.name, "Foo");
        assert_eq!(impl_item.members.len(), 2);
        assert!(impl_item.members[0].is_public);
        assert!(!impl_item.members[1].is_public);
    }

    #[test]
    fn extracts_typescript_class_members() {
        let src = "export class Circle {\n  radius: number;\n  area() { return 0; }\n}\n";
        let items = extract_items(src, SupportLang::TypeScript);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].entry.name, "Circle");
        assert!(items[0].is_exported);
        let names: Vec<_> = items[0]
            .members
            .iter()
            .map(|m| m.entry.name.as_ref())
            .collect();
        assert!(names.contains(&"radius"));
        assert!(names.contains(&"area"));
    }

    #[test]
    fn extracts_python_class_methods() {
        let src = "class Animal:\n    def speak(self):\n        pass\n    def move(self):\n        pass\n";
        let items = extract_items(src, SupportLang::Python);
        assert_eq!(items.len(), 1);
        assert_eq!(items[0].entry.name, "Animal");
        let names: Vec<_> = items[0]
            .members
            .iter()
            .map(|m| m.entry.name.as_ref())
            .collect();
        assert!(names.contains(&"speak"));
        assert!(names.contains(&"move"));
    }

    #[test]
    fn renders_greppable_rows() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "pub fn alpha() {}\n").unwrap();
        let r = outline(dir.path(), &dir.path().join("a.rs"), None, &Unguarded);
        assert_eq!(r.body, "1:pub fn alpha() {}  [function exported]");
        assert!(!r.body.contains("a.rs"));
    }

    #[test]
    fn multi_file_groups_rows_under_path_headers() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("a.rs"), "pub fn alpha() {}\n").unwrap();
        std::fs::write(dir.path().join("b.rs"), "pub fn beta() {}\n").unwrap();
        let r = outline(dir.path(), dir.path(), Some("**/*.rs"), &Unguarded);
        assert!(r
            .body
            .contains("a.rs\n1:pub fn alpha() {}  [function exported]"));
        assert!(r
            .body
            .contains("b.rs\n1:pub fn beta() {}  [function exported]"));
        assert_eq!((r.matches, r.files), (2, 2));
    }

    #[test]
    fn counts_survive_a_path_that_looks_like_an_entry_row() {
        let files = vec![
            ("1:odd.rs".to_string(), "pub fn alpha() {}\n".to_string()),
            ("--.rs".to_string(), "pub fn beta() {}\n".to_string()),
        ];
        let r = outline_texts(&files, None);
        assert_eq!(
            (r.matches, r.files),
            (2, 2),
            "`1:odd.rs` reads as an entry row and `--.rs` as a group separator; counts are taken at assembly"
        );
    }

    #[test]
    fn a_single_file_outline_counts_entries_and_no_files() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "pub fn alpha() {}\npub fn beta() {}\n",
        )
        .unwrap();
        let r = outline(dir.path(), &dir.path().join("a.rs"), None, &Unguarded);
        assert_eq!((r.matches, r.files), (2, 0));
    }
}
