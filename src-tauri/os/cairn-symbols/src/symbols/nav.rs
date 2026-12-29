use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::path::Path;

use ast_grep_language::SupportLang;
use memchr::memmem::Finder;
use rayon::prelude::*;

use super::engine::{lang_for_path, parse, SymbolNode};
use super::grammar::{self, LangSpec};
use super::render::{render_locations, render_locations_with_context, LocationHit, Rendered};
use super::walk::{build_globset, relative, source_files, SourceAccess};

fn cap_locations(hits: &mut Vec<LocationHit>, limit: Option<usize>) -> Option<(usize, usize)> {
    let total = hits.len();
    let limit = limit?;
    if total <= limit {
        return None;
    }
    hits.truncate(limit);
    Some((limit, total))
}

fn with_window_notice(mut rendered: Rendered, window: Option<(usize, usize)>) -> Rendered {
    let Some((shown, total)) = window else {
        return rendered;
    };
    rendered.body.push_str(&format!(
        "\n[locations 1\u{2013}{shown} of {total} — raise head_limit to see the rest]"
    ));
    rendered
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SymbolOp {
    Card,
    Definition,
    References,
    Callers,
    Implementations,
}

pub fn query_texts(
    files: &[(String, String)],
    op: Option<SymbolOp>,
    name: &str,
    glob: Option<&str>,
    proj: &NavProjection,
) -> Rendered {
    query_bytes(files, op, name, glob, proj)
}

pub fn query_bytes(
    files: &[(String, impl AsRef<[u8]> + Sync)],
    op: Option<SymbolOp>,
    name: &str,
    glob: Option<&str>,
    proj: &NavProjection,
) -> Rendered {
    if name.trim().is_empty() {
        return Rendered::message("append a symbol name (ops: card|definition|references|callers|implementations; default: card)");
    }
    let globset = match glob.map(build_globset).transpose() {
        Ok(set) => set,
        Err(error) => return Rendered::message(error),
    };
    let op = op.unwrap_or(SymbolOp::Card);
    let needles = required_needles(op, name);
    let selected = |path: &str| {
        let path = Path::new(path);
        super::walk::matches_glob(globset.as_ref(), path)
            .then(|| lang_for_path(path))
            .flatten()
    };
    let scanned: Vec<_> = files
        .par_iter()
        .filter_map(|(path, bytes)| {
            let lang = selected(path)?;
            let (source, hits) = scan_bytes(bytes.as_ref(), lang, op, name, &needles)?;
            Some((path.as_str(), source, hits))
        })
        .collect();
    if op == SymbolOp::Card {
        return render_card(scanned, name, proj);
    }

    let mut hits: Vec<_> = scanned
        .into_iter()
        .flat_map(|(path, source, hits)| hits.locations(path, source, op))
        .collect();
    let window = cap_locations(&mut hits, proj.limit);
    let rendered = if proj.before == 0 && proj.after == 0 {
        render_locations(&hits)
    } else {
        let paths: BTreeSet<_> = hits.iter().map(|hit| hit.path.as_str()).collect();
        let source_map = files
            .iter()
            .filter(|(path, _)| paths.contains(path.as_str()))
            .filter_map(|(path, bytes)| {
                selected(path)?;
                Some((path.as_str(), std::str::from_utf8(bytes.as_ref()).ok()?))
            })
            .collect();
        super::render::render_locations_with_text_context(
            &source_map,
            &hits,
            proj.before,
            proj.after,
        )
    };
    with_window_notice(rendered, window)
}

fn required_needles(op: SymbolOp, name: &str) -> Vec<Finder<'_>> {
    if matches!(op, SymbolOp::Card | SymbolOp::Definition) {
        // WHY: Qualified declarations insert separators between source slices;
        // the other card sections match full source slices, which also contain these parts.
        name.split("::")
            .flat_map(|part| part.split('.'))
            .filter(|part| !part.is_empty())
            .map(Finder::new)
            .collect()
    } else {
        vec![Finder::new(name)]
    }
}

fn scan_bytes<'a>(
    bytes: &'a [u8],
    lang: SupportLang,
    op: SymbolOp,
    name: &str,
    needles: &[Finder<'_>],
) -> Option<(&'a str, FileHits)> {
    scan_candidate(bytes, lang, op, name, needles, |bytes| {
        std::str::from_utf8(bytes).ok()
    })
}

fn scan_candidate<B: AsRef<[u8]>, S: AsRef<str>>(
    bytes: B,
    lang: SupportLang,
    op: SymbolOp,
    name: &str,
    needles: &[Finder<'_>],
    decode: impl FnOnce(B) -> Option<S>,
) -> Option<(S, FileHits)> {
    if !needles
        .iter()
        .all(|needle| needle.find(bytes.as_ref()).is_some())
    {
        return None;
    }
    let source = decode(bytes)?;
    let hits = scan(source.as_ref(), lang, op, name);
    (!hits.is_empty()).then_some((source, hits))
}

impl SymbolOp {
    pub fn as_str(&self) -> &'static str {
        match self {
            SymbolOp::Card => "card",
            SymbolOp::Definition => "definition",
            SymbolOp::References => "references",
            SymbolOp::Callers => "callers",
            SymbolOp::Implementations => "implementations",
        }
    }

    pub fn from_name(name: &str) -> Option<SymbolOp> {
        Some(match name {
            "card" => SymbolOp::Card,
            "definition" => SymbolOp::Definition,
            "references" => SymbolOp::References,
            "callers" => SymbolOp::Callers,
            "implementations" => SymbolOp::Implementations,
            _ => return None,
        })
    }
}

#[derive(Debug, Clone, Copy, Default)]
pub struct NavProjection {
    pub before: usize,
    pub after: usize,
    pub limit: Option<usize>,
}

pub fn query(
    root: &Path,
    dir: &Path,
    op: Option<SymbolOp>,
    name: &str,
    glob: Option<&str>,
    proj: &NavProjection,
    access: &dyn SourceAccess,
) -> Rendered {
    if name.trim().is_empty() {
        return Rendered::message(
            "append a symbol name, e.g. `/IssueStatus` with `?op=references` \
             (ops: card|definition|references|callers|implementations; default: card)",
        );
    }
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(err) => return Rendered::message(err),
        },
        None => None,
    };
    let files = source_files(root, dir, globset.as_ref(), access);
    let op = op.unwrap_or(SymbolOp::Card);
    let needles = required_needles(op, name);
    if op == SymbolOp::Card {
        let scanned: Vec<_> = files
            .par_iter()
            .filter_map(|(path, lang)| {
                let bytes = access.read(path).ok()?;
                let (source, hits) = scan_candidate(bytes, *lang, op, name, &needles, |bytes| {
                    String::from_utf8(bytes).ok()
                })?;
                Some((relative(root, path).to_string_lossy(), source, hits))
            })
            .collect();
        return render_card(scanned, name, proj);
    }

    let mut hits: Vec<_> = files
        .par_iter()
        .filter_map(|(path, lang)| {
            let bytes = access.read(path).ok()?;
            let (source, hits) = scan_bytes(&bytes, *lang, op, name, &needles)?;
            Some(hits.locations(&relative(root, path).to_string_lossy(), source, op))
        })
        .collect::<Vec<_>>()
        .into_iter()
        .flatten()
        .collect();
    let window = cap_locations(&mut hits, proj.limit);
    let rendered = if proj.before == 0 && proj.after == 0 {
        render_locations(&hits)
    } else {
        render_locations_with_context(root, &hits, proj.before, proj.after, access)
    };
    with_window_notice(rendered, window)
}

#[derive(Debug, PartialEq, Eq)]
pub struct Declaration {
    pub qualified_name: String,
    pub signature: String,
    pub start_line: usize,
    pub end_line: usize,
    pub byte_range: std::ops::Range<usize>,
}

pub struct DeclarationLookup {
    pub matches: Vec<Declaration>,
    pub outline_names: Vec<String>,
}

pub fn declarations_in(src: &str, lang: SupportLang, name: &str) -> Option<DeclarationLookup> {
    if !matches!(
        lang,
        SupportLang::Rust
            | SupportLang::Cpp
            | SupportLang::C
            | SupportLang::Java
            | SupportLang::TypeScript
            | SupportLang::Tsx
            | SupportLang::JavaScript
            | SupportLang::Python
            | SupportLang::Go
    ) {
        return None;
    }
    let ast = parse(src, lang);
    let root = ast.root();
    let (declarations, impls): (Vec<_>, Vec<_>) = root
        .dfs()
        .filter_map(|node| {
            matching_declaration(&node, lang, name).map(|qualified| (node, qualified))
        })
        .partition(|(node, _)| node.kind() != "impl_item");
    let matches = if declarations.is_empty() {
        impls
    } else {
        declarations
    }
    .into_iter()
    .map(|(node, qualified_name)| {
        let outer = declaration_wrapper(&node);
        let (start_line, start_byte) = leading_declaration_start(src, &outer, lang);
        let end = outer.end_pos();
        let end_line = end.line() + usize::from(end.column(&outer) != 0);
        let header = declaration_header(src, &node);
        let signature = if header.trim().is_empty() {
            super::engine::first_line(&node.text())
        } else {
            header.split_whitespace().collect::<Vec<_>>().join(" ")
        };
        Declaration {
            qualified_name,
            signature,
            start_line,
            end_line: end_line.max(start_line + 1),
            byte_range: start_byte..outer.range().end,
        }
    })
    .collect();
    let outline_names = root_declaration_names(&root, lang);
    Some(DeclarationLookup {
        matches,
        outline_names,
    })
}

fn root_declaration_names(root: &SymbolNode, lang: SupportLang) -> Vec<String> {
    let mut seen = BTreeSet::new();
    root_declarations(root, lang)
        .map(|(name, _)| name)
        .filter(|name| seen.insert(name.clone()))
        .collect()
}

pub(crate) fn root_declarations<'r>(
    root: &SymbolNode<'r>,
    lang: SupportLang,
) -> impl Iterator<Item = (String, SymbolNode<'r>)> {
    root.dfs()
        .filter(at_file_root)
        .filter_map(move |node| Some((declaration_name(&node, lang)?, node)))
        .collect::<Vec<_>>()
        .into_iter()
}

fn at_file_root(node: &SymbolNode) -> bool {
    node.ancestors()
        .find(|ancestor| {
            !matches!(
                ancestor.kind().as_ref(),
                "export_statement"
                    | "decorated_definition"
                    | "template_declaration"
                    | "lexical_declaration"
                    | "variable_declaration"
                    | "type_declaration"
            )
        })
        .is_some_and(|ancestor| ancestor.parent().is_none())
}

fn is_module_binding(node: &SymbolNode) -> bool {
    at_file_root(node)
        || node.parent().is_some_and(|declaration| {
            let scope = declaration.parent().and_then(|parent| {
                if parent.kind() == "export_statement" {
                    parent.parent()
                } else {
                    Some(parent)
                }
            });
            scope.is_some_and(|scope| {
                scope.kind() == "statement_block"
                    && scope.parent().is_some_and(|module| {
                        matches!(
                            module.kind().as_ref(),
                            "internal_module" | "module" | "namespace_declaration"
                        )
                    })
            })
        })
}

fn is_function_binding(node: &SymbolNode) -> bool {
    node.kind() == "variable_declarator"
        && node.field("value").is_some_and(|value| {
            matches!(
                value.kind().as_ref(),
                "arrow_function" | "function_expression" | "generator_function"
            )
        })
}

fn matching_declaration(node: &SymbolNode, lang: SupportLang, name: &str) -> Option<String> {
    let bare = declaration_name(node, lang)?;
    let separator = match lang {
        SupportLang::Rust | SupportLang::Cpp => "::",
        _ => ".",
    };
    let mut containers: Vec<_> = node
        .ancestors()
        .filter(|ancestor| {
            is_declaration_container(ancestor.kind().as_ref())
                || is_function_binding(ancestor)
                || matches!(
                    ancestor.kind().as_ref(),
                    "function_definition"
                        | "function_item"
                        | "function_declaration"
                        | "generator_function_declaration"
                        | "method_definition"
                        | "method_declaration"
                )
        })
        .filter_map(|ancestor| declaration_name(&ancestor, lang))
        .collect();
    containers.reverse();
    if lang == SupportLang::Cpp && bare.contains("::") {
        containers.clear();
    }
    if lang == SupportLang::Go && node.kind() == "method_declaration" {
        if let Some(receiver) = node
            .field("receiver")
            .and_then(|receiver| receiver.children().find_map(|param| param.field("type")))
            .and_then(|ty| nominal_type_name(&ty))
        {
            containers.push(receiver);
        }
    }
    containers.push(bare.clone());
    let qualified = containers.join(separator);
    let leaf = bare.rsplit(separator).next().unwrap_or(&bare);
    let suffix_match = qualified
        .strip_suffix(name)
        .is_some_and(|prefix| prefix.ends_with(separator));
    (name == leaf || name == qualified || suffix_match).then_some(qualified)
}

fn is_declaration_container(kind: &str) -> bool {
    matches!(
        kind,
        "impl_item"
            | "trait_item"
            | "struct_item"
            | "enum_item"
            | "mod_item"
            | "class_declaration"
            | "abstract_class_declaration"
            | "interface_declaration"
            | "enum_declaration"
            | "class_definition"
            | "class_specifier"
            | "struct_specifier"
            | "union_specifier"
            | "enum_specifier"
            | "namespace_definition"
            | "internal_module"
    )
}

pub(crate) fn declaration_name(node: &SymbolNode, lang: SupportLang) -> Option<String> {
    let kind = node.kind();
    if matches!(lang, SupportLang::Cpp | SupportLang::C) {
        if matches!(
            kind.as_ref(),
            "class_specifier" | "struct_specifier" | "union_specifier" | "enum_specifier"
        ) {
            node.field("body")?;
        }
        if matches!(
            kind.as_ref(),
            "function_definition" | "field_declaration" | "declaration"
        ) {
            if let Some(name) = node.field("declarator").and_then(c_function_name) {
                return Some(name);
            }
        }
    }
    if kind == "impl_item" {
        return nominal_type_name(&node.field("type")?);
    }
    if kind == "variable_declarator" {
        let name = node.field("name")?;
        return (name.kind() == "identifier"
            && (is_function_binding(node) || is_module_binding(node)))
        .then(|| name.text().into_owned());
    }
    if grammar::spec(lang).is_decl(&kind)
        || super::outline::is_outline_declaration(&kind)
        || is_declaration_container(&kind)
        || matches!(
            kind.as_ref(),
            "type_spec" | "type_alias" | "constructor_declaration"
        )
    {
        return node.field("name").map(|name| name.text().into_owned());
    }
    None
}

fn nominal_type_name(node: &SymbolNode) -> Option<String> {
    match node.kind().as_ref() {
        "generic_type" | "reference_type" => nominal_type_name(&node.field("type")?),
        "scoped_type_identifier" | "qualified_type" => nominal_type_name(&node.field("name")?),
        "pointer_type" => node.children().find_map(|child| nominal_type_name(&child)),
        "dynamic_type" => node
            .field("trait")
            .as_ref()
            .and_then(nominal_type_name)
            .or_else(|| node.children().find_map(|child| nominal_type_name(&child))),
        "type_identifier" | "identifier" | "primitive_type" => Some(node.text().into_owned()),
        _ => None,
    }
}

fn c_function_name(mut node: SymbolNode<'_>) -> Option<String> {
    let mut function = false;
    loop {
        function |= node.kind() == "function_declarator";
        let next = node.field("declarator").or_else(|| {
            matches!(
                node.kind().as_ref(),
                "reference_declarator" | "parenthesized_declarator"
            )
            .then(|| {
                node.children().find(|child| {
                    matches!(
                        child.kind().as_ref(),
                        "identifier"
                            | "field_identifier"
                            | "qualified_identifier"
                            | "function_declarator"
                            | "pointer_declarator"
                            | "reference_declarator"
                            | "parenthesized_declarator"
                    )
                })
            })
            .flatten()
        });
        match next {
            Some(inner) => node = inner,
            None => return function.then(|| node.text().into_owned()),
        }
    }
}

fn declaration_wrapper<'r>(node: &SymbolNode<'r>) -> SymbolNode<'r> {
    let mut outer = node.clone();
    while let Some(parent) = outer.parent().filter(|parent| {
        matches!(
            parent.kind().as_ref(),
            "decorated_definition" | "export_statement" | "template_declaration"
        ) || (matches!(
            parent.kind().as_ref(),
            "lexical_declaration" | "variable_declaration" | "type_declaration"
        ) && parent
            .children()
            .filter(|child| {
                matches!(
                    child.kind().as_ref(),
                    "variable_declarator" | "type_spec" | "type_alias"
                )
            })
            .count()
            == 1)
    }) {
        outer = parent;
    }
    outer
}

fn leading_declaration_start(src: &str, node: &SymbolNode, lang: SupportLang) -> (usize, usize) {
    let mut line = node.start_pos().line();
    let mut next_byte = node.range().start;
    for sibling in node.prev_all() {
        let text = sibling.text();
        let leading = match sibling.kind().as_ref() {
            "attribute_item" | "decorator" => true,
            "line_comment" | "block_comment" | "comment" => {
                (text.starts_with("///") && !text.starts_with("////"))
                    || (text.starts_with("/**") && !text.starts_with("/***"))
                    || (lang == SupportLang::Go && text.starts_with("//"))
            }
            _ => false,
        };
        let range = sibling.range();
        let prefix = src[..range.start].rsplit('\n').next().unwrap_or("");
        let trailing_breaks = text.len() - text.trim_end_matches(['\n', '\r']).len();
        let gap = &src[range.end - trailing_breaks..next_byte];
        if !leading
            || !prefix.trim().is_empty()
            || !gap.trim().is_empty()
            || gap.bytes().filter(|&byte| byte == b'\n').count() > 1
        {
            break;
        }
        line = sibling.start_pos().line();
        next_byte = range.start;
    }
    let prefix = src[..next_byte].rsplit('\n').next().unwrap_or("");
    let start = if prefix.trim().is_empty() {
        next_byte - prefix.len()
    } else {
        next_byte
    };
    (line, start)
}

#[cfg(test)]
fn lines_for(src: &str, lang: SupportLang, op: SymbolOp, name: &str) -> Vec<usize> {
    scan(src, lang, op, name)
        .into_lines(op)
        .into_iter()
        .collect()
}

#[derive(Default)]
struct FileHits {
    definitions: BTreeMap<usize, (usize, Option<String>)>,
    declaration_names: BTreeSet<usize>,
    references: BTreeSet<usize>,
    callers: BTreeSet<usize>,
    implementations: BTreeSet<usize>,
}

impl FileHits {
    fn is_empty(&self) -> bool {
        self.definitions.is_empty()
            && self.references.is_empty()
            && self.callers.is_empty()
            && self.implementations.is_empty()
    }

    fn into_lines(self, op: SymbolOp) -> BTreeSet<usize> {
        match op {
            SymbolOp::Definition => self.definitions.into_keys().collect(),
            SymbolOp::References => self.references,
            SymbolOp::Callers => self.callers,
            SymbolOp::Implementations => self.implementations,
            SymbolOp::Card => unreachable!(),
        }
    }

    fn locations(self, path: &str, source: &str, op: SymbolOp) -> Vec<LocationHit> {
        self.into_lines(op)
            .into_iter()
            .map(|line0| LocationHit {
                path: path.to_string(),
                line: (line0 as u32) + 1,
                snippet: line_text(source, line0),
            })
            .collect()
    }
}

fn scan(src: &str, lang: SupportLang, op: SymbolOp, name: &str) -> FileHits {
    let spec = grammar::spec(lang);
    let ast = parse(src, lang);
    let mut hits = FileHits::default();
    let wants = |section| op == SymbolOp::Card || op == section;
    for node in ast.root().dfs() {
        if wants(SymbolOp::Definition)
            && spec.is_decl(node.kind().as_ref())
            && matching_declaration(&node, lang, name).is_some()
        {
            let excerpt = (op == SymbolOp::Card).then(|| declaration_excerpt(src, &node));
            hits.definitions
                .insert(node.start_pos().line(), (node.end_pos().line(), excerpt));
            if op == SymbolOp::Card {
                if let Some(name_node) = node.field("name") {
                    hits.declaration_names.insert(name_node.start_pos().line());
                }
            }
        }
        if wants(SymbolOp::References)
            && node.kind().ends_with("identifier")
            && node.text().as_ref() == name
        {
            hits.references.insert(node.start_pos().line());
        }
        if wants(SymbolOp::Callers)
            && spec.is_call(node.kind().as_ref())
            && call_callee(&node, spec).as_deref() == Some(name)
        {
            if let Some(line) = enclosing_decl_line(&node, spec) {
                hits.callers.insert(line);
            }
        }
        if wants(SymbolOp::Implementations) {
            if let Some(line) = implementation_line(&node, name) {
                hits.implementations.insert(line);
            }
        }
    }
    hits
}

const CARD_DEFAULT_LIMIT: usize = 10;
const CARD_EXCERPT_CHARS: usize = 160;

#[derive(Default)]
struct CardSection {
    rows: Vec<String>,
    total: usize,
}

impl CardSection {
    fn add(
        &mut self,
        path: &str,
        source: &[&str],
        locations: impl IntoIterator<Item = (usize, usize, Option<String>)>,
        proj: &NavProjection,
    ) {
        let limit = proj.limit.unwrap_or(CARD_DEFAULT_LIMIT);
        for (start, end, excerpt) in locations {
            self.total += 1;
            if self.rows.len() >= limit {
                continue;
            }
            let location = if end > start {
                format!("{}-{}", start + 1, end + 1)
            } else {
                (start + 1).to_string()
            };
            let mut row = format!(
                "{path}:{location}: {}",
                excerpt.unwrap_or_else(|| card_excerpt(
                    source
                        .get(start)
                        .copied()
                        .unwrap_or_default()
                        .trim()
                        .chars()
                ))
            );
            let context_start = start.saturating_sub(proj.before);
            let context_end = start
                .saturating_add(proj.after)
                .saturating_add(1)
                .min(source.len());
            for (line, text) in source
                .iter()
                .enumerate()
                .take(context_end)
                .skip(context_start)
            {
                if line != start {
                    write!(
                        row,
                        "\n  {}- {}",
                        line + 1,
                        card_excerpt(text.trim().chars())
                    )
                    .unwrap();
                }
            }
            self.rows.push(row);
        }
    }

    fn render(self, heading: &str) -> String {
        let shown = self.rows.len();
        let mut body = format!("## {heading}\n");
        if self.total == 0 {
            body.push_str("No results");
        } else {
            body.push_str(&self.rows.join("\n"));
            if shown < self.total {
                if shown > 0 {
                    body.push('\n');
                }
                write!(
                    body,
                    "[showing {shown} of {} — raise head_limit to see the rest]",
                    self.total
                )
                .unwrap();
            }
        }
        body
    }
}

fn declaration_header<'a>(src: &'a str, node: &SymbolNode) -> &'a str {
    let range = node.range();
    let leads_statement = node.kind() == "variable_declarator"
        && !node
            .prev_all()
            .any(|sibling| sibling.kind() == "variable_declarator");
    let start = if let Some(statement) = node.parent().filter(|_| leads_statement) {
        statement.range().start
    } else {
        node.children()
            .find(|child| child.kind() != "decorator")
            .map_or(range.start, |child| child.range().start)
    };
    let end = node
        .field("body")
        .or_else(|| node.field("value")?.field("body"))
        .map_or(range.end, |body| body.range().start);
    src.get(start..end).unwrap_or_default()
}

fn declaration_excerpt(src: &str, node: &SymbolNode) -> String {
    let mut words = declaration_header(src, node).split_whitespace();
    let first = words.next().into_iter().flat_map(str::chars);
    card_excerpt(first.chain(words.flat_map(|word| std::iter::once(' ').chain(word.chars()))))
}

fn card_excerpt(mut chars: impl Iterator<Item = char>) -> String {
    let mut excerpt: String = chars.by_ref().take(CARD_EXCERPT_CHARS).collect();
    if chars.next().is_some() {
        excerpt.push('…');
    }
    excerpt
}

fn render_card<P: AsRef<str>, S: AsRef<str>>(
    sources: impl IntoIterator<Item = (P, S, FileHits)>,
    name: &str,
    proj: &NavProjection,
) -> Rendered {
    let [mut definitions, mut implementations, mut callers, mut references] =
        std::array::from_fn::<_, 4, _>(|_| CardSection::default());
    for (path, source, mut hits) in sources {
        let path = path.as_ref();
        let source = source.as_ref();
        if hits.is_empty() {
            continue;
        }
        hits.references.retain(|line| {
            !hits.definitions.contains_key(line)
                && !hits.declaration_names.contains(line)
                && !hits.callers.contains(line)
        });
        let lines: Vec<_> = source.lines().collect();
        let rows = |lines: BTreeSet<usize>| lines.into_iter().map(|line| (line, line, None));
        definitions.add(
            path,
            &lines,
            hits.definitions
                .into_iter()
                .map(|(start, (end, excerpt))| (start, end, excerpt)),
            proj,
        );
        implementations.add(path, &lines, rows(hits.implementations), proj);
        callers.add(path, &lines, rows(hits.callers), proj);
        references.add(path, &lines, rows(hits.references), proj);
    }
    let mut sections = vec![
        format!("# Symbol: {name}"),
        definitions.render("Definitions"),
    ];
    if implementations.total > 0 {
        sections.push(implementations.render("Implementations"));
    }
    sections.push(callers.render("Callers"));
    sections.push(references.render("References"));
    Rendered::message(sections.join("\n\n"))
}

fn call_callee(node: &SymbolNode, spec: &LangSpec) -> Option<String> {
    for field in spec.callee_fields() {
        if let Some(callee) = node.field(field) {
            if let Some(name) = trailing_identifier(&callee) {
                return Some(name);
            }
        }
    }
    None
}

fn enclosing_decl_line(node: &SymbolNode, spec: &LangSpec) -> Option<usize> {
    node.ancestors()
        .find(|ancestor| {
            let kind = ancestor.kind();
            spec.is_decl(&kind)
                && ancestor.field("name").is_some()
                && (kind != "variable_declarator" || is_function_binding(ancestor))
        })
        .map(|ancestor| ancestor.start_pos().line())
}

fn implementation_line(node: &SymbolNode, name: &str) -> Option<usize> {
    match node.kind().as_ref() {
        "impl_item" => {
            let names = [node.field("trait"), node.field("type")]
                .into_iter()
                .flatten()
                .any(|target| nominal_type_name(&target).as_deref() == Some(name));
            names.then(|| node.start_pos().line())
        }
        "class_declaration" | "abstract_class_declaration" | "interface_declaration" => {
            let hit = node.children().any(|child| {
                child.kind().as_ref() == "class_heritage"
                    && child
                        .dfs()
                        .any(|n| n.kind().ends_with("identifier") && n.text().as_ref() == name)
            });
            hit.then(|| node.start_pos().line())
        }
        _ => None,
    }
}

fn trailing_identifier(node: &SymbolNode) -> Option<String> {
    let mut last = None;
    for descendant in node.dfs() {
        if descendant.kind().ends_with("identifier") {
            last = Some(descendant.text().to_string());
        }
    }
    last
}

fn line_text(src: &str, line0: usize) -> String {
    src.lines()
        .nth(line0)
        .map(str::trim)
        .map(str::to_string)
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn query(
        root: &Path,
        dir: &Path,
        op: Option<SymbolOp>,
        name: &str,
        glob: Option<&str>,
        proj: &NavProjection,
    ) -> Rendered {
        super::query(
            root,
            dir,
            op,
            name,
            glob,
            proj,
            &super::super::walk::Unguarded,
        )
    }

    fn unfiltered(
        files: &[(String, String)],
        op: SymbolOp,
        name: &str,
        proj: &NavProjection,
    ) -> Rendered {
        let sources = files.iter().filter_map(|(path, source)| {
            let lang = lang_for_path(Path::new(path))?;
            Some((path.as_str(), source.as_str(), lang))
        });
        if op == SymbolOp::Card {
            return render_card(
                sources.map(|(path, source, lang)| (path, source, scan(source, lang, op, name))),
                name,
                proj,
            );
        }
        let mut hits = sources
            .clone()
            .flat_map(|(path, source, lang)| {
                scan(source, lang, op, name).locations(path, source, op)
            })
            .collect();
        let window = cap_locations(&mut hits, proj.limit);
        let rendered = if proj.before == 0 && proj.after == 0 {
            render_locations(&hits)
        } else {
            let sources = sources.map(|(path, source, _)| (path, source)).collect();
            super::super::render::render_locations_with_text_context(
                &sources,
                &hits,
                proj.before,
                proj.after,
            )
        };
        with_window_notice(rendered, window)
    }

    #[test]
    fn parallel_prefilter_preserves_unfiltered_navigation() {
        let dir = tempfile::tempdir().unwrap();
        let mut files: Vec<_> = [
            ("z.rs", "trait Mark {}\nstruct Client<T>(T);\nimpl<T> Mark for Client<T> {}\nimpl<T> Client<T> {\n fn fetch(&self) {}\n}\nimpl Mark for &Client<i32> {}\nfn invoke(c: Client<i32>) { c.fetch(); }\n"),
            ("x.cpp", "namespace outer { struct Client { void fetch(); }; }\nvoid outer::Client::fetch() {}\n"),
            ("w.c", "void fetch(void) {}\nvoid invoke(void) { fetch(); }\n"),
            ("v.ts", "interface Mark {}\nclass Client implements Mark {\n fetch() {}\n invoke() { this.fetch(); }\n}\n"),
            ("u.tsx", "class Client { fetch() { return <div />; } }\n"),
            ("t.js", "class Client { fetch() {} }\n"),
            ("s.py", "class Client:\n def fetch(self): pass\n def invoke(self): self.fetch()\n"),
            ("r.go", "package p\ntype Client struct {}\nfunc (c *Client) fetch() {}\nfunc invoke(c Client) { c.fetch() }\n"),
            ("q.java", "class Client {\n void fetch() {}\n void invoke() { fetch(); }\n}\n"),
            ("b.rs", "// Client::fetch\nfn prefetch() {}\n"),
            ("a.rs", "// leading context\nfn fetch() {}\nfn invoke() { fetch(); }\n// trailing context\n"),
            ("no-match.rs", "fn unrelated() {}\n"),
            ("notes.txt", "fn fetch() {}\n"),
        ]
        .into_iter()
        .map(|(path, source)| (path.to_owned(), source.to_owned()))
        .collect();
        for (path, source) in &files {
            std::fs::write(dir.path().join(path), source).unwrap();
        }
        std::fs::write(dir.path().join("invalid.rs"), b"fn fetch() {}\n\xff").unwrap();
        let mut bytes: Vec<_> = files
            .iter()
            .map(|(path, source)| {
                (
                    path.clone(),
                    std::sync::Arc::<[u8]>::from(source.as_bytes()),
                )
            })
            .collect();
        bytes.push((
            "invalid.rs".into(),
            std::sync::Arc::from(&b"fn fetch() {}\n\xff"[..]),
        ));

        let mut disk_order = files.clone();
        disk_order.sort_by(|a, b| a.0.cmp(&b.0));
        for name in [
            "fetch",
            "Client",
            "Mark",
            "Client::fetch",
            "outer::Client::fetch",
            "Client.fetch",
            "absent",
        ] {
            for op in [
                SymbolOp::Card,
                SymbolOp::Definition,
                SymbolOp::References,
                SymbolOp::Callers,
                SymbolOp::Implementations,
            ] {
                for (before, after, limit) in [
                    (0, 0, None),
                    (1, 0, Some(0)),
                    (0, 1, Some(1)),
                    (2, 2, Some(4)),
                ] {
                    let proj = NavProjection {
                        before,
                        after,
                        limit,
                    };
                    let expected = unfiltered(&files, op, name, &proj);
                    assert_eq!(
                        query_bytes(&bytes, Some(op), name, None, &proj),
                        expected,
                        "bytes: {op:?} {name} {proj:?}"
                    );
                    assert_eq!(
                        query_texts(&files, Some(op), name, None, &proj),
                        expected,
                        "text: {op:?} {name} {proj:?}"
                    );
                    assert_eq!(
                        query(dir.path(), dir.path(), Some(op), name, None, &proj),
                        unfiltered(&disk_order, op, name, &proj),
                        "disk: {op:?} {name} {proj:?}"
                    );
                }
            }
        }

        files.reverse();
        let proj = NavProjection {
            limit: Some(1),
            ..NavProjection::default()
        };
        assert_ne!(
            query_texts(&files, None, "fetch", None, &proj),
            query_bytes(&bytes, None, "fetch", None, &proj)
        );
    }

    #[test]
    fn finds_qualified_definitions() {
        let cases = [
            (
                SupportLang::Rust,
                "impl pkg::Foo<Bar> {\n    fn method() {}\n}\n",
                "Foo::method",
            ),
            (
                SupportLang::Rust,
                "impl Trait for Foo<Bar> {\n    fn method() {}\n}\n",
                "Foo::method",
            ),
            (
                SupportLang::TypeScript,
                "class Client {\n    fetch() {}\n}\n",
                "Client.fetch",
            ),
            (
                SupportLang::Python,
                "class Client:\n    def fetch(self): pass\n",
                "Client.fetch",
            ),
        ];
        let results: Vec<_> = cases
            .into_iter()
            .map(|(lang, src, name)| lines_for(src, lang, SymbolOp::Definition, name))
            .collect();
        assert_eq!(results, vec![vec![1]; 4]);
    }

    #[test]
    fn symbol_ranges_include_only_attached_documentation_and_decorators() {
        let cases = [
            (
                SupportLang::Rust,
                "/// detached\n\n/// attached\n#[cfg(test)]\nstruct Foo;\n",
                "Foo",
                "/// attached\n#[cfg(test)]\nstruct Foo;",
                2,
            ),
            (
                SupportLang::TypeScript,
                "class Client {\n    /** attached */\n    @cached\n    fetch() {}\n}\n",
                "Client.fetch",
                "    /** attached */\n    @cached\n    fetch() {}",
                1,
            ),
            (
                SupportLang::Python,
                "class Client:\n    # ordinary comment\n    @cached\n    def fetch(self): pass\n",
                "Client.fetch",
                "    @cached\n    def fetch(self): pass",
                2,
            ),
            (
                SupportLang::Cpp,
                "class Client { int fetch() { return 1; } };\n",
                "Client::fetch",
                "int fetch() { return 1; }",
                0,
            ),
        ];
        for (lang, src, qualified, expected, start) in cases {
            let found = declarations_in(src, lang, qualified).unwrap();
            let [declaration] = found.matches.as_slice() else {
                panic!("{qualified}: {:?}", found.matches);
            };
            assert_eq!(
                &src[declaration.byte_range.clone()],
                expected,
                "{qualified}"
            );
            assert_eq!(declaration.start_line, start, "{qualified}");
            assert_eq!(
                declaration.end_line,
                start + expected.lines().count(),
                "{qualified}"
            );
        }
    }

    #[test]
    fn qualified_symbol_lookup_keeps_overloads_in_source_order() {
        let src = "class Client {\n    fetch(x: number): number;\n    fetch(x: string): string;\n    fetch(x: any) { return x; }\n}\n";
        for name in ["Client.fetch", "fetch"] {
            let found = declarations_in(src, SupportLang::TypeScript, name).unwrap();
            assert_eq!(found.matches.len(), 3, "{:?}", found.matches);
            assert!(found
                .matches
                .iter()
                .all(|hit| hit.qualified_name == "Client.fetch"));
            assert_eq!(
                found
                    .matches
                    .iter()
                    .map(|hit| hit.start_line)
                    .collect::<Vec<_>>(),
                [1, 2, 3]
            );
            assert!(found.matches[0].signature.contains("x: number"));
            assert!(found.matches[1].signature.contains("x: string"));
        }
    }

    #[test]
    fn outline_members_do_not_expand_project_wide_definitions() {
        let src = "struct Request { path: String }\n";
        let found = declarations_in(src, SupportLang::Rust, "Request::path").unwrap();
        assert_eq!(found.matches.len(), 1);
        assert!(lines_for(src, SupportLang::Rust, SymbolOp::Definition, "path").is_empty());
        assert!(scan(src, SupportLang::Rust, SymbolOp::Card, "path")
            .definitions
            .is_empty());
    }

    #[test]
    fn rust_impl_blocks_are_fallbacks_for_type_lookups() {
        let impls = "impl Foo { fn first() {} }\nimpl Trait for Foo { fn second() {} }\n";
        let complete = format!("struct Foo;\n{impls}");
        let found = declarations_in(&complete, SupportLang::Rust, "Foo").unwrap();
        assert_eq!(found.matches.len(), 1);
        assert_eq!(
            &complete[found.matches[0].byte_range.clone()],
            "struct Foo;"
        );
        let found = declarations_in(impls, SupportLang::Rust, "Foo").unwrap();
        assert_eq!(found.matches.len(), 2);
    }

    #[test]
    fn declaration_forms_are_resolved_without_treating_type_uses_as_definitions() {
        let cases = [
            (SupportLang::C, "struct Foo { int a; }; void f(struct Foo *p) {} struct Foo *g(void) { return 0; }", "Foo", "struct Foo { int a; }"),
            (SupportLang::Cpp, "class A { int& get() { return x; } void fetch(); }; enum class Color { Red };", "A::get", "int& get() { return x; }"),
            (SupportLang::Cpp, "class A { void fetch(); };", "A::fetch", "void fetch();"),
            (SupportLang::Cpp, "enum class Color { Red };", "Color", "enum class Color { Red }"),
            (SupportLang::TypeScript, "export const useFoo = () => { return 1; };", "useFoo", "export const useFoo = () => { return 1; };"),
            (SupportLang::Go, "type Client struct {}\n// Fetch returns one.\nfunc (c *Client) Fetch() int { return 1 }", "Client.Fetch", "// Fetch returns one.\nfunc (c *Client) Fetch() int { return 1 }"),
            (SupportLang::Java, "class A { A() {} }", "A.A", "A() {}"),
            (SupportLang::Rust, "trait T {}\nimpl dyn T { fn go() {} }", "T::go", "fn go() {}"),
        ];
        for (lang, src, name, expected) in cases {
            let found = declarations_in(src, lang, name).unwrap();
            assert_eq!(found.matches.len(), 1, "{name}: {:?}", found.matches);
            assert_eq!(
                &src[found.matches[0].byte_range.clone()],
                expected,
                "{name}"
            );
        }
        let rust = "trait T {}\nimpl dyn T { fn go() {} }";
        assert_eq!(
            lines_for(rust, SupportLang::Rust, SymbolOp::Implementations, "T"),
            [1]
        );
        for (lang, src, name) in [
            (
                SupportLang::TypeScript,
                "export const useFoo = () => {};",
                "useFoo",
            ),
            (SupportLang::Go, "type Client struct {}", "Client"),
        ] {
            let miss = declarations_in(src, lang, "missing").unwrap();
            assert_eq!(miss.outline_names, [name]);
        }
    }

    #[test]
    fn local_bindings_and_nested_functions_do_not_shadow_qualified_declarations() {
        let js_cases = [
            (
                "class A { data() { const data = 1; return data; } }",
                "A.data",
                "data() { const data = 1; return data; }",
            ),
            (
                "class A { fetch() {} go() { const fetch = 1; return fetch; } }",
                "A.fetch",
                "fetch() {}",
            ),
            (
                "export function data() {} function other() { const data = 2; }",
                "data",
                "export function data() {}",
            ),
        ];
        for lang in [SupportLang::JavaScript, SupportLang::TypeScript] {
            for (src, name, expected) in js_cases {
                let found = declarations_in(src, lang, name).unwrap();
                assert_eq!(found.matches.len(), 1, "{name}: {:?}", found.matches);
                assert_eq!(&src[found.matches[0].byte_range.clone()], expected);
            }
        }
        let ts = "namespace N { export const fetch = () => 1; }";
        let found = declarations_in(ts, SupportLang::TypeScript, "N.fetch").unwrap();
        assert_eq!(found.matches.len(), 1, "{:?}", found.matches);

        let python =
            "class A:\n    def fetch(self): pass\n    def go(self):\n        def fetch(): pass\n";
        let found = declarations_in(python, SupportLang::Python, "A.fetch").unwrap();
        assert_eq!(found.matches.len(), 1, "{:?}", found.matches);
    }

    #[test]
    fn script_bindings_are_definitions_with_clean_excerpts() {
        let src = "const getEnv = ({env}, extend) => {\n    return secret(env);\n};\nexport const foo = async (x) => {\n    return x;\n};\nvar old = function () { return 1; };\nconst gen = function* () { yield 1; };\nconst limit = 3, pick = () => 4;\n";
        for path in ["index.js", "index.ts", "index.tsx"] {
            let files = [(path.to_string(), src.to_string())];
            for (name, line, row) in [
                ("getEnv", 0, "1-3: const getEnv = ({env}, extend) =>\n"),
                ("foo", 3, "4-6: const foo = async (x) =>\n"),
                ("old", 6, "7: var old = function ()\n"),
                ("gen", 7, "8: const gen = function* ()\n"),
                ("limit", 8, "9: const limit = 3\n"),
                ("pick", 8, "9: pick = () =>\n"),
            ] {
                let lang = lang_for_path(Path::new(path)).unwrap();
                assert_eq!(
                    lines_for(src, lang, SymbolOp::Definition, name),
                    [line],
                    "{path} {name}"
                );
                let card = query_texts(&files, None, name, None, &NavProjection::default());
                assert!(
                    card.body.contains(&format!("## Definitions\n{path}:{row}")),
                    "{}",
                    card.body
                );
            }
        }
    }

    #[test]
    fn nested_function_bindings_resolve_without_local_scalars() {
        let binding =
            "const revalidate = async () => {\n        const now = Date.now();\n        return now;\n    };";
        let body = format!("{{\n    const now = Date.now();\n    const {{ a }} = load();\n    {binding}\n    return revalidate;\n}}");
        for lang in [
            SupportLang::JavaScript,
            SupportLang::TypeScript,
            SupportLang::Tsx,
        ] {
            for src in [
                format!("function useSWRV() {body}\n"),
                format!("export const useSWRV = () => {body};\n"),
            ] {
                for name in ["revalidate", "useSWRV.revalidate"] {
                    let found = declarations_in(&src, lang, name).unwrap();
                    let [hit] = found.matches.as_slice() else {
                        panic!("{name}: {:?}", found.matches);
                    };
                    assert_eq!(src[hit.byte_range.clone()].trim_start(), binding);
                    assert_eq!(hit.qualified_name, "useSWRV.revalidate");
                    assert_eq!(hit.signature, "const revalidate = async () =>");
                }
                assert_eq!(
                    lines_for(&src, lang, SymbolOp::Definition, "revalidate"),
                    [3]
                );
                for local in ["now", "a"] {
                    assert!(declarations_in(&src, lang, local)
                        .unwrap()
                        .matches
                        .is_empty());
                    assert!(lines_for(&src, lang, SymbolOp::Definition, local).is_empty());
                }
                assert_eq!(
                    declarations_in(&src, lang, "missing")
                        .unwrap()
                        .outline_names,
                    ["useSWRV"]
                );
            }
        }

        let src = format!(
            "interface Response {{\n    revalidate: Function\n}}\nfunction useSWRV() {body}\n"
        );
        let names = |name| {
            declarations_in(&src, SupportLang::TypeScript, name)
                .unwrap()
                .matches
                .into_iter()
                .map(|hit| hit.qualified_name)
                .collect::<Vec<_>>()
        };
        assert_eq!(
            names("revalidate"),
            ["Response.revalidate", "useSWRV.revalidate"]
        );
        assert_eq!(names("useSWRV.revalidate"), ["useSWRV.revalidate"]);
    }

    #[test]
    fn function_bindings_are_callers_but_scalar_bindings_are_not() {
        let src = "const top = () => {\n    const value = load();\n    return value;\n};\nconst eager = load();\nfunction outer() {\n    const inner = () => load();\n    const value = load();\n}\n";
        for lang in [SupportLang::JavaScript, SupportLang::TypeScript] {
            assert_eq!(lines_for(src, lang, SymbolOp::Callers, "load"), [0, 5, 6]);
        }
    }

    #[test]
    fn miss_lists_only_top_level_names_that_can_be_read() {
        for (lang, src, expected) in [
            (
                SupportLang::C,
                "void alpha() {} int beta() { return 1; }",
                &["alpha", "beta"][..],
            ),
            (
                SupportLang::TypeScript,
                "const { a, b } = load(); export const useFoo = () => {};",
                &["useFoo"][..],
            ),
        ] {
            let miss = declarations_in(src, lang, "not_here").unwrap();
            assert_eq!(miss.outline_names, expected);
            for name in expected {
                assert_eq!(declarations_in(src, lang, name).unwrap().matches.len(), 1);
            }
        }
    }

    #[test]
    fn finds_rust_definition() {
        let src = "fn alpha() {}\nstruct Beta;\nfn gamma() { alpha(); }\n";
        let lines = lines_for(src, SupportLang::Rust, SymbolOp::Definition, "alpha");
        assert_eq!(lines, vec![0]);
        let beta = lines_for(src, SupportLang::Rust, SymbolOp::Definition, "Beta");
        assert_eq!(beta, vec![1]);
    }

    #[test]
    fn finds_references_across_occurrences() {
        let src = "fn alpha() {}\nfn gamma() { alpha(); alpha(); }\n";
        let lines = lines_for(src, SupportLang::Rust, SymbolOp::References, "alpha");
        assert_eq!(lines, vec![0, 1]);
    }

    #[test]
    fn finds_callers_as_enclosing_function() {
        let src = "fn alpha() {}\nfn gamma() {\n    alpha();\n}\n";
        let lines = lines_for(src, SupportLang::Rust, SymbolOp::Callers, "alpha");
        assert_eq!(lines, vec![1]);
    }

    #[test]
    fn finds_rust_trait_implementations() {
        let src = "trait Greet {}\nstruct Foo;\nimpl Greet for Foo {}\n";
        let lines = lines_for(src, SupportLang::Rust, SymbolOp::Implementations, "Greet");
        assert_eq!(lines, vec![2]);
        let on_foo = lines_for(src, SupportLang::Rust, SymbolOp::Implementations, "Foo");
        assert_eq!(on_foo, vec![2]);
    }

    #[test]
    fn finds_typescript_implements() {
        let src = "interface Shape {}\nclass Circle implements Shape {}\n";
        let lines = lines_for(
            src,
            SupportLang::TypeScript,
            SymbolOp::Implementations,
            "Shape",
        );
        assert_eq!(lines, vec![1]);
    }

    #[test]
    fn finds_python_definition_and_callers() {
        let src = "def helper():\n    pass\n\ndef main():\n    helper()\n";
        let defs = lines_for(src, SupportLang::Python, SymbolOp::Definition, "helper");
        assert_eq!(defs, vec![0]);
        let callers = lines_for(src, SupportLang::Python, SymbolOp::Callers, "helper");
        assert_eq!(callers, vec![3]);
    }

    #[test]
    fn card_classifies_and_caps_each_section_after_deduplication() {
        let files = vec![
            (
                "a.rs".into(),
                concat!(
                    "trait Target {\n",
                    "}\n",
                    "impl Target for A {}\n",
                    "impl Target for B {}\n",
                    "fn first() { Target(); }\n",
                    "fn second() { Target(); }\n",
                    "fn mention() { let _ = Target; }\n",
                )
                .into(),
            ),
            ("b.rs".into(), "trait Target {}\n".into()),
        ];
        let proj = NavProjection {
            limit: Some(1),
            ..Default::default()
        };
        let bare = query_texts(&files, None, "Target", Some("a.rs"), &proj);
        let explicit = query_texts(&files, Some(SymbolOp::Card), "Target", Some("a.rs"), &proj);
        assert_eq!(bare, explicit);
        assert_eq!(
            bare.body,
            concat!(
                "# Symbol: Target\n\n",
                "## Definitions\na.rs:1-2: trait Target\n\n",
                "## Implementations\na.rs:3: impl Target for A {}\n",
                "[showing 1 of 2 — raise head_limit to see the rest]\n\n",
                "## Callers\na.rs:5: fn first() { Target(); }\n",
                "[showing 1 of 2 — raise head_limit to see the rest]\n\n",
                "## References\na.rs:3: impl Target for A {}\n",
                "[showing 1 of 3 — raise head_limit to see the rest]",
            )
        );
        let all = query_texts(&files, None, "Target", None, &proj);
        assert!(all.body.contains("trait Target\n[showing 1 of 2"));
    }

    #[test]
    fn card_shows_wrapped_and_decorated_declaration_headers() {
        let files = [
            (
                "a.rs".into(),
                "pub async fn target(\n    value: usize,\n) -> usize {\n    value\n}\n".into(),
            ),
            (
                "b.ts".into(),
                "@Dec()\nexport class target extends Base {\n    member = 1;\n}\n".into(),
            ),
            (
                "c.ts".into(),
                "@Dec()\nclass target extends Base {\n    member = 1;\n}\n".into(),
            ),
        ];
        let card = query_texts(&files, None, "target", None, &NavProjection::default());
        assert!(
            card.body
                .contains("a.rs:1-5: pub async fn target( value: usize, ) -> usize"),
            "{}",
            card.body
        );
        assert!(
            card.body.contains("b.ts:2-4: class target extends Base"),
            "{}",
            card.body
        );
        assert!(
            card.body.contains("c.ts:1-4: class target extends Base"),
            "{}",
            card.body
        );
    }

    #[test]
    fn limit_caps_rows_and_says_what_it_elided() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "fn alpha() {}\nfn beta() { alpha(); }\nfn gamma() { alpha(); }\n",
        )
        .unwrap();
        let proj = NavProjection {
            limit: Some(1),
            ..Default::default()
        };
        let r = query(
            dir.path(),
            dir.path(),
            Some(SymbolOp::References),
            "alpha",
            None,
            &proj,
        );
        let lines: Vec<&str> = r.body.lines().collect();
        assert_eq!(lines.len(), 3, "body: {}", r.body);
        assert_eq!(lines[0], "a.rs", "body: {}", r.body);
        assert!(lines[1].starts_with("1:"), "body: {}", r.body);
        assert_eq!(
            lines[2], "[locations 1\u{2013}1 of 3 \u{2014} raise head_limit to see the rest]",
            "body: {}",
            r.body
        );

        let complete = query(
            dir.path(),
            dir.path(),
            Some(SymbolOp::References),
            "alpha",
            None,
            &NavProjection::default(),
        );
        assert_eq!(complete.body.lines().count(), 4, "body: {}", complete.body);
        assert!(!complete.body.contains("raise head_limit"));
    }

    #[test]
    fn context_includes_surrounding_lines() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "fn alpha() {}\nfn beta() {\n    alpha();\n}\n",
        )
        .unwrap();
        let proj = NavProjection {
            before: 1,
            after: 1,
            limit: None,
        };
        let r = query(
            dir.path(),
            dir.path(),
            Some(SymbolOp::Callers),
            "alpha",
            None,
            &proj,
        );
        assert!(r.body.starts_with("a.rs\n"), "body: {}", r.body);
        assert!(r.body.contains("\n2:"), "body: {}", r.body);
        assert!(r.body.contains("\n1-"), "body: {}", r.body);
        assert!(r.body.contains("\n3-    alpha();"), "body: {}", r.body);
    }

    #[test]
    fn default_projection_matches_bare_rows() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(
            dir.path().join("a.rs"),
            "fn alpha() {}\nfn beta() { alpha(); }\n",
        )
        .unwrap();
        let r = query(
            dir.path(),
            dir.path(),
            Some(SymbolOp::Definition),
            "alpha",
            None,
            &NavProjection::default(),
        );
        assert_eq!(r.body, "a.rs\n1:fn alpha() {}");
    }
}
