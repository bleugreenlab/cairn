use super::{
    language::{children, Language},
    paths,
};
use std::collections::BTreeSet;
use tree_sitter::Node;

// WHY: Segment bytes are persisted as mount cache inputs. Changes to extraction output
// must bump extractor in bench/cairn-sim/main.ts so old mounts cannot be reused.
const WHOLE_FILE_TOKENS: usize = 1000;

const CONTAINER_TOKENS: usize = 400;

fn grammar(path: &str) -> Option<Language> {
    match paths::extension(path).to_lowercase().as_str() {
        "tsx" | "jsx" | "js" | "mjs" | "cjs" => Some(Language::Tsx),
        "rs" => Some(Language::Rust),
        "ts" | "mts" | "cts" => Some(Language::TypeScript),
        "c" | "cc" | "cpp" | "cxx" | "h" | "hh" | "hpp" | "hxx" | "ipp" | "tpp" | "inl" => {
            Some(Language::Cpp)
        }
        "py" | "pyi" => Some(Language::Python),
        "go" => Some(Language::Go),
        _ => None,
    }
}

fn members(item: Node<'_>) -> Option<Node<'_>> {
    let mut n = item;
    loop {
        n = match n.kind() {
            "export_statement" => n.child_by_field_name("declaration")?,
            "decorated_definition" => n.child_by_field_name("definition")?,
            "template_declaration" | "expression_statement" => children(n).last()?,
            "preproc_ifdef" | "preproc_if" => return Some(n),
            "impl_item"
            | "trait_item"
            | "mod_item"
            | "foreign_mod_item"
            | "class_declaration"
            | "abstract_class_declaration"
            | "internal_module"
            | "module"
            | "class_definition"
            | "class_specifier"
            | "struct_specifier"
            | "namespace_definition"
            | "linkage_specification" => return n.child_by_field_name("body"),
            _ => return None,
        }
    }
}

fn leads(kind: &str) -> bool {
    matches!(
        kind,
        "comment"
            | "line_comment"
            | "block_comment"
            | "attribute_item"
            | "inner_attribute_item"
            | "decorator"
            | "access_specifier"
    )
}

fn is_prelude(n: Node<'_>) -> bool {
    match n.kind() {
        "use_declaration"
        | "extern_crate_declaration"
        | "import_statement"
        | "import_from_statement"
        | "future_import_statement"
        | "import_declaration"
        | "package_clause"
        | "preproc_include"
        | "preproc_def"
        | "using_declaration" => true,
        "mod_item" => n.child_by_field_name("body").is_none(),
        "export_statement" => n.child_by_field_name("source").is_some(),
        _ => false,
    }
}

fn cuts(path: &str, text: &str) -> BTreeSet<usize> {
    let mut out = BTreeSet::new();
    let Some(tree) = grammar(path).and_then(|grammar| grammar.parse(text)) else {
        return out;
    };
    let mut containers = vec![tree.root_node()];
    while let Some(container) = containers.pop() {
        let mut leading = None;
        let mut previous_prelude = false;
        let mut first = true;
        for item in children(container) {
            let line = text[..item.start_byte()].rfind('\n').map_or(0, |at| at + 1);
            if !text[line..item.start_byte()].trim().is_empty() {
                continue;
            }
            if leads(item.kind()) {
                leading.get_or_insert(line);
                continue;
            }
            let start = leading.take().unwrap_or(line);
            let prelude = is_prelude(item);

            if !first && !(prelude && previous_prelude) {
                out.insert(start);
            }
            first = false;
            previous_prelude = prelude;
            if estimate_tokens(&text[item.byte_range()]) > CONTAINER_TOKENS {
                containers.extend(members(item));
            }
        }
    }
    out
}

fn chunks<'a>(path: &str, text: &'a str) -> Vec<&'a str> {
    let mut out = Vec::new();
    let mut start = 0;
    for end in cuts(path, text).into_iter().chain([text.len()]) {
        let mut size = 0;
        for line in text[start..end].split_inclusive('\n') {
            if size > 0 && (size + line.len()).div_ceil(4) > WHOLE_FILE_TOKENS {
                out.push(&text[start..start + size]);
                start += size;
                size = 0;
            }
            size += line.len();
        }
        if size > 0 {
            out.push(&text[start..end]);
        }
        start = end;
    }
    out
}

fn partition<'a>(path: &str, text: &'a str) -> Vec<&'a str> {
    if text.trim().is_empty() {
        Vec::new()
    } else if estimate_tokens(text) <= WHOLE_FILE_TOKENS {
        vec![text]
    } else {
        chunks(path, text)
    }
}

fn estimate_tokens(text: &str) -> usize {
    text.len().div_ceil(4)
}

pub fn canonical_segments(path: &str, content: &str) -> Vec<Segment> {
    partition(path, content)
        .into_iter()
        .map(|chunk| Segment::new(path, chunk))
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Segment {
    pub path: String,
    pub framed: String,
}

impl Segment {
    fn new(path: &str, content: &str) -> Self {
        let framed = if path.is_empty() {
            format!("\n{content}\n")
        } else {
            format!("\n// === FILE: {path} ===\n{content}\n")
        };
        Self {
            path: path.into(),
            framed,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serving_bytes_match_upstream_frames() {
        assert_eq!(
            Segment::new("src/a b.rs", "  α\r\n\n").framed.as_bytes(),
            "\n// === FILE: src/a b.rs ===\n  α\r\n\n\n".as_bytes()
        );
        assert_eq!(Segment::new("a", "").framed, "\n// === FILE: a ===\n\n");
        assert_eq!(
            Segment::new("", "// === FILE: a ===\n").framed,
            "\n// === FILE: a ===\n\n"
        );
    }

    #[test]
    fn canonical_chunks_partition_large_files_at_items() {
        #[derive(serde::Deserialize)]
        struct Case {
            name: String,
            path: String,
            text: String,
            diff: String,
        }

        let cases: Vec<Case> =
            serde_json::from_str(include_str!("fixtures/canonical_tiers.json")).unwrap();
        assert_eq!(cases.len(), 5);
        for case in cases {
            let language = &case.name;
            let path = &case.path;
            let text = case.text.as_str();
            let grown = text.to_owned() + &text.replace("tore", "torage");
            let source = grown.as_str();
            assert!(estimate_tokens(source) > 1000, "{language}");
            let header = Segment::new(path, "").framed.len() - 1;
            let segments = canonical_segments(path, source);
            let chunks: Vec<_> = segments
                .iter()
                .map(|s| &s.framed[header..s.framed.len() - 1])
                .collect();
            assert_eq!(chunks.concat(), source, "{language}");
            assert!(chunks.len() > 20, "{language}: {}", chunks.len());
            assert!(chunks.iter().all(|c| estimate_tokens(c) <= 1000));

            let old = case.diff.lines().find(|l| l.starts_with('-')).unwrap();
            let new = case.diff.lines().find(|l| l.starts_with('+')).unwrap();
            let edited = source.replacen(&old[1..], &new[1..], 1);
            assert_ne!(edited, source);
            let known: BTreeSet<_> = segments.iter().map(|s| &s.framed).collect();
            let changed = canonical_segments(path, &edited)
                .iter()
                .filter(|s| !known.contains(&s.framed))
                .count();
            assert_eq!(changed, 1, "{language}");
        }
    }

    #[test]
    fn canonical_chunks_cover_unparsed_and_oversized_items() {
        let table = format!(
            "static T: [u32; 9000] = [\n{}];\n",
            "    1, 2, 3,\n".repeat(3000)
        );
        let prose = "A line of prose.\n".repeat(1000);
        let one_line = "x".repeat(9000);
        for (path, source) in [
            ("src/table.rs", &table),
            ("README.md", &prose),
            ("src/min.js", &one_line),
        ] {
            let header = Segment::new(path, "").framed.len() - 1;
            let body: String = canonical_segments(path, source)
                .iter()
                .map(|s| &s.framed[header..s.framed.len() - 1])
                .collect();
            assert_eq!(&body, source, "{path}");
        }
        assert_eq!(canonical_segments("README.md", &prose).len(), 5);
        assert!(canonical_segments("empty.rs", " \n").is_empty());
    }
}
