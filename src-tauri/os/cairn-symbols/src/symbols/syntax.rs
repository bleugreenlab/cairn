use std::borrow::Cow;
use std::collections::HashMap;
use std::fmt;
use std::path::Path;
use std::sync::LazyLock;

use ast_grep_language::SupportLang;
use regex::Regex;

use super::engine::{first_line, lang_for_path, parse, SymbolNode};

pub const MAX_SOURCE_BYTES: usize = 512 * 1024;
pub const MAX_REPORTED: usize = 5;
const MAX_COLLECTED: usize = 256;
const MAX_SNIPPET_CHARS: usize = 40;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyntaxError {
    pub line: usize,
    pub column: usize,
    pub description: String,
}

impl fmt::Display for SyntaxError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{}:{}: {}", self.line, self.column, self.description)
    }
}

fn checked_language(path: &Path) -> Option<SupportLang> {
    // WHY: a `.h` file may be C or C++, and parsing C++ as C reports errors in valid code.
    if path.extension().is_some_and(|extension| extension == "h") {
        return None;
    }
    lang_for_path(path).filter(|lang| {
        matches!(
            lang,
            SupportLang::Rust
                | SupportLang::TypeScript
                | SupportLang::Tsx
                | SupportLang::JavaScript
                | SupportLang::Python
                | SupportLang::Go
                | SupportLang::C
                | SupportLang::Cpp
        )
    })
}

pub fn is_checked(path: &Path, bytes: usize) -> bool {
    bytes <= MAX_SOURCE_BYTES && checked_language(path).is_some()
}

pub fn introduced_errors(path: &Path, before: Option<&str>, after: &str) -> Vec<SyntaxError> {
    let Some(lang) = checked_language(path) else {
        return Vec::new();
    };
    if after.len().max(before.map_or(0, str::len)) > MAX_SOURCE_BYTES {
        return Vec::new();
    }
    let mut errors = collect(after, lang);
    if errors.is_empty() {
        return errors;
    }
    let mut existing = HashMap::<String, usize>::new();
    for error in before.map(|text| collect(text, lang)).unwrap_or_default() {
        *existing.entry(error.description).or_default() += 1;
    }
    errors.retain(|error| match existing.get_mut(&error.description) {
        Some(count) if *count > 0 => {
            *count -= 1;
            false
        }
        _ => true,
    });
    errors.truncate(MAX_REPORTED);
    errors
}

static IMPORT_CALL: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r#"\bimport\([ \t]*(?:"[^"\n]*"|'[^'\n]*')[ \t]*\)"#).expect("valid pattern")
});

// WHY: the bundled TypeScript grammar rejects the valid types `typeof import("x")` and
// `import("x").Name`. An identifier of the same length parses there and moves no other node.
fn mask_import_types(src: &str) -> Cow<'_, str> {
    IMPORT_CALL.replace_all(src, |found: &regex::Captures<'_>| {
        let call = found.get(0).expect("a match has a whole");
        let mut rest = src[call.end()..].chars();
        let next = rest.next();
        let names_member = next == Some('.')
            && rest
                .next()
                .is_some_and(|c| c.is_alphabetic() || c == '_' || c == '$');
        let ends = !next.is_some_and(|c| c.is_alphanumeric() || c == '_' || c == '$');
        let queried = src[..call.start()]
            .trim_end_matches([' ', '\t'])
            .ends_with("typeof");
        if names_member || (queried && ends) {
            "_".repeat(call.as_str().chars().count())
        } else {
            call.as_str().to_string()
        }
    })
}

fn collect(src: &str, lang: SupportLang) -> Vec<SyntaxError> {
    let errors = parse_errors(src, lang);
    if errors.is_empty() || !matches!(lang, SupportLang::TypeScript | SupportLang::Tsx) {
        return errors;
    }
    match mask_import_types(src) {
        Cow::Owned(masked) if masked != src => parse_errors(&masked, lang),
        _ => errors,
    }
}

fn parse_errors(src: &str, lang: SupportLang) -> Vec<SyntaxError> {
    let ast = parse(src, lang);
    let mut errors = Vec::new();
    let mut pending = vec![ast.root()];
    while let Some(node) = pending.pop() {
        if errors.len() == MAX_COLLECTED {
            break;
        }
        if node.is_missing() {
            errors.push(at(&node, format!("missing `{}`", node.kind())));
        } else if node.is_error() {
            errors.push(describe(&node));
        } else if node.get_inner_node().has_error() {
            let first = pending.len();
            pending.extend(node.children());
            pending[first..].reverse();
        }
    }
    errors
}

fn at(node: &SymbolNode<'_>, description: String) -> SyntaxError {
    let start = node.start_pos();
    SyntaxError {
        line: start.line() + 1,
        column: start.column(node) + 1,
        description,
    }
}

fn describe(error: &SymbolNode<'_>) -> SyntaxError {
    let mut open = Vec::new();
    for child in error.children() {
        let kind = child.kind();
        match kind.as_ref() {
            "{" | "(" | "[" => open.push(child.clone()),
            "}" | ")" | "]" => {
                let opener = match kind.as_ref() {
                    "}" => "{",
                    ")" => "(",
                    _ => "[",
                };
                if open.last().is_some_and(|node| node.kind() == opener) {
                    open.pop();
                } else if open.is_empty() {
                    return at(&child, format!("unexpected `{kind}`"));
                }
            }
            _ => {}
        }
    }
    if let Some(opener) = open.last() {
        return at(opener, format!("unclosed `{}`", opener.kind()));
    }
    let line = first_line(&error.text());
    let mut snippet: String = line.chars().take(MAX_SNIPPET_CHARS).collect();
    if snippet.len() < line.len() {
        snippet.push('…');
    }
    at(error, format!("unexpected `{snippet}`"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::{Duration, Instant};

    fn fresh(path: &str, src: &str) -> Vec<String> {
        introduced_errors(Path::new(path), None, src)
            .iter()
            .map(ToString::to_string)
            .collect()
    }

    const CLEAN: [(&str, &str); 8] = [
        ("a.rs", "fn main() {\n    let x = 1;\n}\n"),
        (
            "a.ts",
            "export const f = (x: number) => {\n  return x;\n};\n",
        ),
        ("a.tsx", "export const F = () => <p>hi</p>;\n"),
        ("a.js", "function f() { return 1; }\n"),
        ("a.py", "def f(x):\n    return (x)\n"),
        ("a.go", "package main\n\nfunc main() {\n}\n"),
        ("a.c", "int main(void) { return 0; }\n"),
        ("a.cpp", "class A { int x; };\n"),
    ];

    #[test]
    fn clean_files_report_nothing() {
        for (path, src) in CLEAN {
            assert_eq!(fresh(path, src), [""; 0], "{path}");
        }
    }

    #[test]
    fn broken_files_name_the_exact_position() {
        for (path, src, expected) in [
            (
                "a.rs",
                "fn main() {\n    let x = 1;\n",
                "1:11: unclosed `{`",
            ),
            (
                "a.rs",
                "fn main() {\n    let x = (1;\n}\n",
                "2:15: missing `)`",
            ),
            ("a.rs", "fn a() {}\n}\n", "2:1: unexpected `}`"),
            (
                "a.ts",
                "export function f() {\n  return 1;\n",
                "2:12: missing `}`",
            ),
            ("a.ts", "const a = [1, 2;\n", "1:16: missing `]`"),
            ("a.ts", "const é = 1; }\n", "1:14: unexpected `}`"),
            ("a.py", "def f(:\n    return 1\n", "1:7: missing `)`"),
            (
                "a.go",
                "package main\n\nfunc main() {\n\tx := 1\n",
                "5:1: missing `}`",
            ),
        ] {
            assert_eq!(fresh(path, src), [expected], "{path} {src:?}");
        }
    }

    #[test]
    fn typescript_import_types_are_valid() {
        let valid = "const a = await load<typeof import(\"./a\")>();\n\
                     const b = f as import('./b').B[];\n\
                     const c = await import(\"./c\");\n";
        assert_eq!(fresh("a.ts", valid), [""; 0]);
        assert_eq!(fresh("a.tsx", valid), [""; 0]);
        assert_eq!(
            fresh("a.ts", "const c = [import(\"./c\");\n"),
            ["1:25: missing `]`"]
        );
        for broken in [
            "const x = import(\"x\")foo;\n",
            "const x = typeof import(\"x\")foo;\n",
            "const a = f<typeof import(\"./a\")>();\nconst x = import(\"x\")foo;\n",
            "const import(\"x\").a = 1;\n",
        ] {
            assert!(!fresh("a.ts", broken).is_empty(), "{broken}");
        }
    }

    #[test]
    fn unsupported_and_oversized_files_are_skipped() {
        assert_eq!(fresh("notes.md", "fn main() {"), [""; 0]);
        assert_eq!(fresh("a.json", "{"), [""; 0]);
        assert_eq!(fresh("a.h", "class A { public: int x; };\n"), [""; 0]);
        let large = format!("fn main() {{\n//{}", "x".repeat(MAX_SOURCE_BYTES));
        assert_eq!(fresh("a.rs", &large), [""; 0]);
    }

    #[test]
    fn only_errors_the_edit_added_are_reported() {
        let path = Path::new("a.rs");
        let before = "fn a() { let x = ; }\nfn b() {}\n";
        assert_eq!(introduced_errors(path, None, before).len(), 1);
        let shifted = format!("// note\n\n{before}");
        assert_eq!(introduced_errors(path, Some(before), &shifted), []);
        let worse = "fn a() { let x = ; }\nfn b() { let y = (1; }\n";
        let added = introduced_errors(path, Some(before), worse);
        assert_eq!(added.len(), 1, "{added:?}");
        assert_eq!(added[0].line, 2);
        assert_eq!(introduced_errors(path, Some(worse), before), []);
    }

    #[test]
    fn reports_are_bounded() {
        let src = "fn a() { let x = ; }\n".repeat(50);
        assert_eq!(fresh("a.rs", &src).len(), MAX_REPORTED);
        let long = format!("fn a() {{}}\n@@@{}\n", "é".repeat(500));
        assert!(fresh("a.rs", &long)
            .iter()
            .all(|text| text.chars().count() < 80));
    }

    #[test]
    fn typical_files_are_checked_within_two_milliseconds() {
        let body = "pub fn add(a: u32, b: u32) -> u32 {\n    let total = a + b;\n    total\n}\n\n";
        let broken = format!("{}fn last() {{\n", body.repeat(60));
        let best = (0..20)
            .map(|_| {
                let started = Instant::now();
                assert!(!introduced_errors(Path::new("a.rs"), None, &broken).is_empty());
                started.elapsed()
            })
            .min()
            .unwrap();
        assert!(best < Duration::from_millis(2), "{best:?}");
    }
}
