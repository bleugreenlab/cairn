use std::ops::Range;
use std::path::Path;

use ast_grep_core::matcher::Pattern;
use ast_grep_core::tree_sitter::StrDoc;
use ast_grep_core::{AstGrep, Language};
use ast_grep_language::{LanguageExt, SupportLang};

pub type Doc = StrDoc<SupportLang>;
pub type SymbolNode<'r> = ast_grep_core::Node<'r, Doc>;

pub fn lang_for_path(path: &Path) -> Option<SupportLang> {
    SupportLang::from_path(path)
}

pub fn parse(src: &str, lang: SupportLang) -> AstGrep<Doc> {
    lang.ast_grep(src)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AstMatch {
    pub(crate) start_line: usize,
    end_line: usize,
    byte_range: Range<usize>,
    text: String,
}

impl AstMatch {
    pub(crate) fn snippet(&self) -> String {
        first_line(&self.text)
    }
}

pub(crate) fn compile_pattern(pattern: &str, lang: SupportLang) -> Result<Pattern, String> {
    if pattern.trim().is_empty() {
        return Err("empty ast pattern".to_string());
    }
    // WHY: ast-grep's Pattern::new panics on a malformed pattern; untrusted ?ast= input must compile here.
    Pattern::try_new(pattern, lang).map_err(|err| format!("invalid ast pattern: {err}"))
}

pub(crate) fn run_pattern(ast: &AstGrep<Doc>, pattern: &Pattern) -> Vec<AstMatch> {
    ast.root()
        .find_all(pattern)
        .map(|m| AstMatch {
            start_line: m.start_pos().line(),
            end_line: m.end_pos().line(),
            byte_range: m.range(),
            text: m.text().to_string(),
        })
        .collect()
}

pub fn search_source(src: &str, lang: SupportLang, pattern: &str) -> Result<Vec<AstMatch>, String> {
    let compiled = compile_pattern(pattern, lang)?;
    let ast = parse(src, lang);
    Ok(run_pattern(&ast, &compiled))
}

pub(crate) fn first_line(text: &str) -> String {
    text.lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or("")
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_language_by_extension() {
        assert_eq!(
            lang_for_path(Path::new("src/lib.rs")),
            Some(SupportLang::Rust)
        );
        assert_eq!(
            lang_for_path(Path::new("a/b.py")),
            Some(SupportLang::Python)
        );
        assert_eq!(lang_for_path(Path::new("main.go")), Some(SupportLang::Go));
        assert_eq!(
            lang_for_path(Path::new("app.ts")),
            Some(SupportLang::TypeScript)
        );
        assert!(lang_for_path(Path::new("notes.unknownext")).is_none());
    }

    #[test]
    fn finds_rust_pattern_matches_with_byte_ranges() {
        let src = "fn alpha() {}\nfn beta() { alpha(); }\n";
        let hits = search_source(src, SupportLang::Rust, "alpha()").unwrap();
        assert!(!hits.is_empty());
        let call = hits.iter().find(|h| h.start_line == 1).unwrap();
        assert_eq!(&src[call.byte_range.clone()], "alpha()");
        assert_eq!(call.snippet(), "alpha()");
    }

    #[test]
    fn metavariable_pattern_matches_function_items() {
        let src = "fn one() {}\nfn two() {}\n";
        let hits = search_source(src, SupportLang::Rust, "fn $NAME() {}").unwrap();
        assert_eq!(hits.len(), 2);
        assert_eq!(hits[0].start_line, 0);
        assert_eq!(hits[1].start_line, 1);
    }

    #[test]
    fn malformed_pattern_reports_error_not_panic() {
        let err = search_source("x = 1", SupportLang::Python, "   ").unwrap_err();
        assert!(err.contains("empty"));
    }

    #[test]
    fn python_pattern_matches() {
        let src = "def greet(name):\n    return name\n";
        let hits = search_source(src, SupportLang::Python, "def $F($A):\n    $$$BODY").unwrap();
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].start_line, 0);
    }
}
