use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::path::{Path, PathBuf};

use ast_grep_language::SupportLang;

use super::engine::{lang_for_path, parse, SymbolNode};
use super::grammar::{self, LangSpec};
use super::render::{render_locations, render_locations_with_context, LocationHit, Rendered};
use super::walk::{build_globset, relative, source_files};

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
    if name.trim().is_empty() {
        return Rendered::message("append a symbol name (ops: card|definition|references|callers|implementations; default: card)");
    }
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(error) => return Rendered::message(error),
        },
        None => None,
    };
    let sources = files
        .iter()
        .filter(|(path, _)| super::walk::matches_glob(globset.as_ref(), Path::new(path)))
        .filter_map(|(path, source)| {
            lang_for_path(Path::new(path)).map(|lang| (path.as_str(), source.as_str(), lang))
        })
        .collect::<Vec<_>>();
    let collect_texts = |op| {
        let mut hits = Vec::new();
        for (path, source, lang) in &sources {
            for line0 in lines_for(source, *lang, op, name) {
                hits.push(LocationHit {
                    path: (*path).to_string(),
                    line: (line0 as u32) + 1,
                    snippet: line_text(source, line0),
                });
            }
        }
        hits
    };
    match op.unwrap_or(SymbolOp::Card) {
        SymbolOp::Card => render_card(sources.iter().copied(), name, proj),
        op => {
            let mut hits = collect_texts(op);
            let window = cap_locations(&mut hits, proj.limit);
            let rendered = if proj.before == 0 && proj.after == 0 {
                render_locations(&hits)
            } else {
                let source_map = sources
                    .iter()
                    .map(|(path, source, _)| (*path, *source))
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
    }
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
    let files = source_files(root, dir, globset.as_ref());
    match op.unwrap_or(SymbolOp::Card) {
        SymbolOp::Card => render_card(
            files.iter().filter_map(|(path, lang)| {
                let source = std::fs::read_to_string(path).ok()?;
                Some((relative(root, path).to_string_lossy(), source, *lang))
            }),
            name,
            proj,
        ),
        op => {
            let mut hits = collect(root, &files, op, name);
            let window = cap_locations(&mut hits, proj.limit);
            let rendered = if proj.before == 0 && proj.after == 0 {
                render_locations(&hits)
            } else {
                render_locations_with_context(root, &hits, proj.before, proj.after)
            };
            with_window_notice(rendered, window)
        }
    }
}

fn collect(
    root: &Path,
    files: &[(PathBuf, SupportLang)],
    op: SymbolOp,
    name: &str,
) -> Vec<LocationHit> {
    let mut hits = Vec::new();
    for (path, lang) in files {
        let Ok(src) = std::fs::read_to_string(path) else {
            continue;
        };
        let lines = lines_for(&src, *lang, op, name);
        for line0 in lines {
            hits.push(LocationHit {
                path: relative(root, path).to_string_lossy().into_owned(),
                line: (line0 as u32) + 1,
                snippet: line_text(&src, line0),
            });
        }
    }
    hits
}

fn lines_for(src: &str, lang: SupportLang, op: SymbolOp, name: &str) -> Vec<usize> {
    let hits = scan(src, lang, op, name);
    match op {
        SymbolOp::Definition => hits.definitions.into_keys().collect(),
        SymbolOp::References => hits.references.into_iter().collect(),
        SymbolOp::Callers => hits.callers.into_iter().collect(),
        SymbolOp::Implementations => hits.implementations.into_iter().collect(),
        SymbolOp::Card => unreachable!(),
    }
}

#[derive(Default)]
struct FileHits {
    definitions: BTreeMap<usize, (usize, Option<String>)>,
    declaration_names: BTreeSet<usize>,
    references: BTreeSet<usize>,
    callers: BTreeSet<usize>,
    implementations: BTreeSet<usize>,
}

fn scan(src: &str, lang: SupportLang, op: SymbolOp, name: &str) -> FileHits {
    let spec = grammar::spec(lang);
    let ast = parse(src, lang);
    let mut hits = FileHits::default();
    let wants = |section| op == SymbolOp::Card || op == section;
    for node in ast.root().dfs() {
        if wants(SymbolOp::Definition) && spec.is_decl(node.kind().as_ref()) {
            if let Some(name_node) = node.field("name") {
                if name_node.text().as_ref() == name {
                    let excerpt = (op == SymbolOp::Card).then(|| declaration_excerpt(src, &node));
                    hits.definitions
                        .insert(node.start_pos().line(), (node.end_pos().line(), excerpt));
                    if op == SymbolOp::Card {
                        hits.declaration_names.insert(name_node.start_pos().line());
                    }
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

fn declaration_excerpt(src: &str, node: &SymbolNode) -> String {
    let range = node.range();
    let start = node
        .children()
        .take_while(|child| child.kind().as_ref() == "decorator")
        .map(|child| child.range().end)
        .last()
        .unwrap_or(range.start);
    let end = node
        .field("body")
        .map_or(range.end, |body| body.range().start);
    let mut words = src.get(start..end).unwrap_or_default().split_whitespace();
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
    sources: impl IntoIterator<Item = (P, S, SupportLang)>,
    name: &str,
    proj: &NavProjection,
) -> Rendered {
    let [mut definitions, mut implementations, mut callers, mut references] =
        std::array::from_fn::<_, 4, _>(|_| CardSection::default());
    for (path, source, lang) in sources {
        let path = path.as_ref();
        let source = source.as_ref();
        let mut hits = scan(source, lang, SymbolOp::Card, name);
        if hits.definitions.is_empty()
            && hits.implementations.is_empty()
            && hits.callers.is_empty()
            && hits.references.is_empty()
        {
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
        .find(|ancestor| spec.is_decl(ancestor.kind().as_ref()) && ancestor.field("name").is_some())
        .map(|ancestor| ancestor.start_pos().line())
}

fn implementation_line(node: &SymbolNode, name: &str) -> Option<usize> {
    match node.kind().as_ref() {
        "impl_item" => {
            let names = [node.field("trait"), node.field("type")]
                .into_iter()
                .flatten()
                .any(|target| trailing_identifier(&target).as_deref() == Some(name));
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
