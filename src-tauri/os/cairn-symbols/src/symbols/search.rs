use std::collections::HashMap;
use std::path::Path;

use ast_grep_core::matcher::Pattern;
use ast_grep_language::SupportLang;

use super::engine::{compile_pattern, lang_for_path, parse, run_pattern};
use super::render::{render_locations, LocationHit, Rendered};
use super::walk::{build_globset, relative, source_files};

pub fn search(root: &Path, target: &Path, pattern: &str, glob: Option<&str>) -> Rendered {
    if target.is_file() {
        return search_file(root, target, pattern);
    }
    search_dir(root, target, pattern, glob)
}

pub fn search_texts(files: &[(String, String)], pattern: &str, glob: Option<&str>) -> Rendered {
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(err) => return Rendered::message(err),
        },
        None => None,
    };
    let mut compiled: HashMap<SupportLang, Option<Pattern>> = HashMap::new();
    let mut compile_err = None;
    let mut any_lang_ok = false;
    let mut hits = Vec::new();
    for (path, src) in files {
        let path_ref = Path::new(path);
        if !super::walk::matches_glob(globset.as_ref(), path_ref) {
            continue;
        }
        let Some(lang) = lang_for_path(path_ref) else {
            continue;
        };
        let compiled =
            compiled
                .entry(lang)
                .or_insert_with(|| match compile_pattern(pattern, lang) {
                    Ok(compiled) => Some(compiled),
                    Err(error) => {
                        compile_err.get_or_insert(error);
                        None
                    }
                });
        let Some(compiled) = compiled else {
            continue;
        };
        any_lang_ok = true;
        hits.extend(collect_hits(path, src, lang, compiled));
    }
    if !any_lang_ok {
        if let Some(error) = compile_err {
            return Rendered::message(error);
        }
    }
    hits.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
    if hits.is_empty() {
        empty_ast_result()
    } else {
        render_locations(&hits)
    }
}

fn collect_hits(
    display_path: &str,
    src: &str,
    lang: SupportLang,
    compiled: &Pattern,
) -> Vec<LocationHit> {
    let ast = parse(src, lang);
    let lines: Vec<&str> = src.lines().collect();
    run_pattern(&ast, compiled)
        .into_iter()
        .map(|m| LocationHit {
            path: display_path.to_string(),
            line: (m.start_line as u32) + 1,
            snippet: lines
                .get(m.start_line)
                .map(|line| line.trim().to_string())
                .unwrap_or_else(|| m.snippet()),
        })
        .collect()
}

fn empty_ast_result() -> Rendered {
    Rendered {
        body: "no matches. `ast` takes an ast-grep pattern — real code with \
               metavariables (`$VAR` matches one node, `$$$` a run of nodes), \
               e.g. `fn $NAME($$$) { $$$ }` (Rust) or `console.log($$$)` (TS). \
               It is not a tree-sitter node-kind name like `function_declaration`."
            .to_string(),
        suffix: Some("0 matches".to_string()),
        matches: 0,
        files: 0,
        lines: Vec::new(),
    }
}

fn hits_for_file(
    root: &Path,
    path: &Path,
    compiled: &Pattern,
    lang: SupportLang,
) -> Vec<LocationHit> {
    let Ok(src) = std::fs::read_to_string(path) else {
        return Vec::new();
    };
    let display = relative(root, path).to_string_lossy().into_owned();
    collect_hits(&display, &src, lang, compiled)
}

pub fn search_text(
    display_path: &str,
    src: &str,
    lang: Option<SupportLang>,
    pattern: &str,
) -> Rendered {
    let Some(lang) = lang else {
        return Rendered::message(format!(
            "no bundled grammar for {display_path} — structural search needs a known file type"
        ));
    };
    let compiled = match compile_pattern(pattern, lang) {
        Ok(pattern) => pattern,
        Err(err) => return Rendered::message(err),
    };
    let hits = collect_hits(display_path, src, lang, &compiled);
    if hits.is_empty() {
        return empty_ast_result();
    }
    render_locations(&hits)
}

fn search_file(root: &Path, path: &Path, pattern: &str) -> Rendered {
    let display = relative(root, path).to_string_lossy().into_owned();
    let src = match std::fs::read_to_string(path) {
        Ok(src) => src,
        Err(err) => return Rendered::message(format!("failed to read {display}: {err}")),
    };
    search_text(&display, &src, lang_for_path(path), pattern)
}

fn search_dir(root: &Path, dir: &Path, pattern: &str, glob: Option<&str>) -> Rendered {
    let globset = match glob {
        Some(raw) => match build_globset(raw) {
            Ok(set) => Some(set),
            Err(err) => return Rendered::message(err),
        },
        None => None,
    };

    let mut compiled: HashMap<SupportLang, Option<Pattern>> = HashMap::new();
    let mut compile_err: Option<String> = None;
    let mut any_lang_ok = false;
    let mut hits: Vec<LocationHit> = Vec::new();

    for (path, lang) in source_files(root, dir, globset.as_ref()) {
        let pattern_for_lang =
            compiled
                .entry(lang)
                .or_insert_with(|| match compile_pattern(pattern, lang) {
                    Ok(compiled) => Some(compiled),
                    Err(err) => {
                        compile_err.get_or_insert(err);
                        None
                    }
                });
        let Some(pattern_for_lang) = pattern_for_lang else {
            continue;
        };
        any_lang_ok = true;
        hits.extend(hits_for_file(root, &path, pattern_for_lang, lang));
    }

    if !any_lang_ok {
        if let Some(err) = compile_err {
            return Rendered::message(err);
        }
    }

    hits.sort_by(|a, b| a.path.cmp(&b.path).then(a.line.cmp(&b.line)));
    if hits.is_empty() {
        return empty_ast_result();
    }
    render_locations(&hits)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn write(dir: &Path, rel: &str, content: &str) {
        let path = dir.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, content).unwrap();
    }

    #[test]
    fn searches_single_file() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "fn one() {}\nfn two() {}\n");
        let r = search(dir.path(), &dir.path().join("a.rs"), "fn $N() {}", None);
        assert_eq!(r.suffix.as_deref(), Some("2 matches"));
        assert_eq!(r.body, "a.rs\n1:fn one() {}\n2:fn two() {}");
    }

    #[test]
    fn walks_directory_and_relativizes_paths() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "src/a.rs", "fn one() {}\n");
        write(dir.path(), "src/b.rs", "fn two() {}\n");
        let r = search(dir.path(), dir.path(), "fn $N() {}", None);
        assert_eq!(r.suffix.as_deref(), Some("2 matches in 2 files"));
        assert_eq!(r.body, "src/a.rs\n1:fn one() {}\n\nsrc/b.rs\n1:fn two() {}");
    }

    #[test]
    fn glob_filters_walked_files() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "fn one() {}\n");
        write(dir.path(), "b.py", "def two():\n    pass\n");
        let r = search(dir.path(), dir.path(), "fn $N() {}", Some("**/*.rs"));
        assert_eq!(r.suffix.as_deref(), Some("1 matches"));
        assert_eq!(r.body, "a.rs\n1:fn one() {}");
    }

    #[test]
    fn search_text_runs_over_in_memory_source() {
        let r = search_text(
            "src/a.rs",
            "fn one() {}\nfn two() {}\n",
            Some(SupportLang::Rust),
            "fn $N() {}",
        );
        assert_eq!(r.suffix.as_deref(), Some("2 matches"));
        assert_eq!(r.body, "src/a.rs\n1:fn one() {}\n2:fn two() {}");
    }

    #[test]
    fn search_text_reconstructs_disk_search_output() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "fn one() {}\nfn two() {}\n");
        let disk = search(dir.path(), &dir.path().join("a.rs"), "fn $N() {}", None);
        let blob = search_text(
            "a.rs",
            "fn one() {}\nfn two() {}\n",
            Some(SupportLang::Rust),
            "fn $N() {}",
        );
        assert_eq!(disk.body, blob.body);
        assert_eq!(disk.suffix, blob.suffix);
    }

    #[test]
    fn zero_match_pattern_hints_at_pattern_grammar() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "const X: i32 = 1;\n");
        let r = search(dir.path(), dir.path(), "fn $N() {}", Some("**/*.rs"));
        assert_eq!(r.suffix.as_deref(), Some("0 matches"));
        assert!(r.body.contains("ast-grep pattern"));
        assert!(r.body.contains("function_declaration"));
    }

    #[test]
    fn snippet_is_the_full_source_line_not_the_node_fragment() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "fn beta() { alpha(); }\n");
        let r = search(dir.path(), &dir.path().join("a.rs"), "alpha()", None);
        assert!(
            r.body.contains("a.rs\n1:fn beta() { alpha(); }"),
            "body: {}",
            r.body
        );
    }

    #[test]
    fn surfaces_compile_error_when_nothing_compiles() {
        let dir = tempfile::tempdir().unwrap();
        write(dir.path(), "a.rs", "fn one() {}\n");
        let r = search(dir.path(), dir.path(), "   ", Some("**/*.rs"));
        assert!(r.body.contains("empty"));
    }
}
