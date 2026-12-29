use std::collections::HashMap;
use std::path::Path;

use ast_grep_core::matcher::{Pattern, PatternNode};
use ast_grep_core::MatchStrictness;
use ast_grep_language::SupportLang;
use globset::GlobSet;
use rayon::prelude::*;

use super::engine::{compile_pattern, lang_for_path, parse, run_pattern};
use super::render::{render_locations, LocationHit, Rendered};
use super::walk::{build_globset, matches_glob, read_text, relative, source_files, SourceAccess};

pub fn search(
    root: &Path,
    target: &Path,
    pattern: &str,
    glob: Option<&str>,
    access: &dyn SourceAccess,
) -> Rendered {
    if target.is_file() {
        return search_file(root, target, pattern, access);
    }
    search_dir(root, target, pattern, glob, access)
}

struct CompiledPattern {
    pattern: Pattern,
    literal: String,
}

impl CompiledPattern {
    fn new(query: &str, lang: SupportLang) -> Result<Self, String> {
        let pattern = compile_pattern(query, lang)?;
        let literal =
            if matches!(pattern.strictness, MatchStrictness::Smart) && !pattern.has_error() {
                required_literal(&pattern.node).to_owned()
            } else {
                String::new()
            };
        Ok(Self { pattern, literal })
    }

    fn hits(&self, path: &str, src: &str, lang: SupportLang) -> Vec<LocationHit> {
        if !self.literal.is_empty() && !src.contains(&self.literal) {
            return Vec::new();
        }
        collect_hits(path, src, lang, &self.pattern)
    }
}

// WHY: Smart compares named terminal text byte-for-byte. Pattern::fixed_string also
// considers anonymous terminals, which match by kind alone and can be skipped after ellipses.
fn required_literal(node: &PatternNode) -> &str {
    match node {
        PatternNode::Terminal {
            text,
            is_named: true,
            ..
        } => text,
        PatternNode::Internal { children, .. } => children
            .iter()
            .map(required_literal)
            .max_by_key(|text| text.len())
            .unwrap_or_default(),
        _ => "",
    }
}

struct SearchQuery<'a> {
    text: &'a str,
    glob: Option<GlobSet>,
    patterns: HashMap<SupportLang, Result<CompiledPattern, String>>,
}

impl<'a> SearchQuery<'a> {
    fn new(text: &'a str, glob: Option<&str>) -> Result<Self, String> {
        Ok(Self {
            text,
            glob: glob.map(build_globset).transpose()?,
            patterns: HashMap::new(),
        })
    }

    fn language(&self, path: &str) -> Option<SupportLang> {
        let path = Path::new(path);
        matches_glob(self.glob.as_ref(), path)
            .then(|| lang_for_path(path))
            .flatten()
    }

    fn prepare(&mut self, lang: SupportLang) -> bool {
        self.patterns
            .entry(lang)
            .or_insert_with(|| CompiledPattern::new(self.text, lang))
            .is_ok()
    }

    fn error(&self, lang: SupportLang) -> Rendered {
        Rendered::message(self.patterns[&lang].as_ref().err().unwrap())
    }

    fn hits(&self, path: &str, src: &str, lang: SupportLang) -> Vec<LocationHit> {
        self.patterns[&lang]
            .as_ref()
            .map_or_else(|_| Vec::new(), |pattern| pattern.hits(path, src, lang))
    }
}

pub fn search_texts(files: &[(String, String)], pattern: &str, glob: Option<&str>) -> Rendered {
    let mut query = match SearchQuery::new(pattern, glob) {
        Ok(query) => query,
        Err(error) => return Rendered::message(error),
    };
    let mut first_failed = None;
    let candidates = files
        .iter()
        .filter_map(|(path, src)| {
            let lang = query.language(path)?;
            if query.prepare(lang) {
                Some((path, src, lang))
            } else {
                first_failed.get_or_insert(lang);
                None
            }
        })
        .collect::<Vec<_>>();
    if let (true, Some(lang)) = (candidates.is_empty(), first_failed) {
        return query.error(lang);
    }
    render_parallel(candidates, |(path, src, lang)| query.hits(path, src, lang))
}

pub fn search_loaded_entries<T>(
    entries: Vec<T>,
    pattern: &str,
    glob: Option<&str>,
    path: impl Fn(&T) -> &str,
    mut load: impl FnMut(&[T]) -> Result<Vec<(String, Vec<u8>)>, String>,
) -> Result<Rendered, String> {
    let mut query = SearchQuery::new(pattern, glob)?;
    let mut candidates = Vec::new();
    let mut rejected = Vec::new();
    for entry in entries {
        if let Some(lang) = query.language(path(&entry)) {
            if query.prepare(lang) {
                candidates.push(entry);
            } else {
                rejected.push(entry);
            }
        }
    }
    if !candidates.is_empty() {
        let texts = load(&candidates)?
            .into_iter()
            .filter_map(|(path, bytes)| {
                let src = String::from_utf8(bytes).ok()?;
                let lang = lang_for_path(Path::new(&path))?;
                Some((path, src, lang))
            })
            .collect::<Vec<_>>();
        if !texts.is_empty() {
            return Ok(render_parallel(texts, |(path, src, lang)| {
                query.hits(&path, &src, lang)
            }));
        }
    }
    // WHY: Only UTF-8 source can trigger a compile diagnostic. When checking
    // rejected grammars, include already-checked blobs in the same load budget.
    if !rejected.is_empty() {
        let checked = candidates.len();
        candidates.append(&mut rejected);
        for (path, bytes) in load(&candidates)?.into_iter().skip(checked) {
            if std::str::from_utf8(&bytes).is_ok() {
                if let Some(lang) = lang_for_path(Path::new(&path)) {
                    return Ok(query.error(lang));
                }
            }
        }
    }
    Ok(empty_ast_result())
}

fn render_parallel<T: Send>(
    candidates: Vec<T>,
    hits: impl Fn(T) -> Vec<LocationHit> + Sync + Send,
) -> Rendered {
    let matches: Vec<_> = candidates.into_par_iter().map(hits).collect();
    render_hits(matches.into_iter().flatten().collect())
}

fn render_hits(mut hits: Vec<LocationHit>) -> Rendered {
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
    let matches = run_pattern(&ast, compiled);
    if matches.is_empty() {
        return Vec::new();
    }
    let lines: Vec<&str> = src.lines().collect();
    matches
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
    let compiled = match CompiledPattern::new(pattern, lang) {
        Ok(pattern) => pattern,
        Err(err) => return Rendered::message(err),
    };
    let hits = compiled.hits(display_path, src, lang);
    if hits.is_empty() {
        return empty_ast_result();
    }
    render_locations(&hits)
}

fn search_file(root: &Path, path: &Path, pattern: &str, access: &dyn SourceAccess) -> Rendered {
    let display = relative(root, path).to_string_lossy().into_owned();
    let src = match read_text(access, path) {
        Ok(src) => src,
        Err(err) => return Rendered::message(format!("failed to read {display}: {err}")),
    };
    search_text(&display, &src, lang_for_path(path), pattern)
}

fn search_dir(
    root: &Path,
    dir: &Path,
    pattern: &str,
    glob: Option<&str>,
    access: &dyn SourceAccess,
) -> Rendered {
    let mut query = match SearchQuery::new(pattern, glob) {
        Ok(query) => query,
        Err(error) => return Rendered::message(error),
    };
    let mut first_failed = None;
    let candidates = source_files(root, dir, query.glob.as_ref(), access)
        .into_iter()
        .filter(|(_, lang)| {
            if query.prepare(*lang) {
                true
            } else {
                first_failed.get_or_insert(*lang);
                false
            }
        })
        .collect::<Vec<_>>();
    if let (true, Some(lang)) = (candidates.is_empty(), first_failed) {
        return query.error(lang);
    }
    render_parallel(candidates, |(path, lang)| {
        let Ok(src) = read_text(access, &path) else {
            return Vec::new();
        };
        query.hits(&relative(root, &path).to_string_lossy(), &src, lang)
    })
}

#[cfg(test)]
mod tests {
    use super::super::walk::Unguarded;
    use super::*;
    use std::fs;

    fn search(root: &Path, target: &Path, pattern: &str, glob: Option<&str>) -> Rendered {
        super::search(root, target, pattern, glob, &Unguarded)
    }

    fn write(dir: &Path, rel: &str, content: &str) {
        let path = dir.join(rel);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, content).unwrap();
    }

    fn serial_search(files: &[(String, String)], pattern: &str, glob: Option<&str>) -> Rendered {
        let globset = match glob.map(build_globset).transpose() {
            Ok(set) => set,
            Err(error) => return Rendered::message(error),
        };
        let mut compiled = HashMap::new();
        let mut first_error = None;
        let mut ran = false;
        let mut hits = Vec::new();
        for (path, src) in files {
            let path_ref = Path::new(path);
            if !matches_glob(globset.as_ref(), path_ref) {
                continue;
            }
            let Some(lang) = lang_for_path(path_ref) else {
                continue;
            };
            match compiled
                .entry(lang)
                .or_insert_with(|| compile_pattern(pattern, lang))
            {
                Ok(pattern) => {
                    ran = true;
                    let ast = parse(src, lang);
                    let lines: Vec<_> = src.lines().collect();
                    hits.extend(run_pattern(&ast, pattern).into_iter().map(|m| {
                        LocationHit {
                            path: path.clone(),
                            line: m.start_line as u32 + 1,
                            snippet: lines
                                .get(m.start_line)
                                .map_or_else(|| m.snippet(), |line| line.trim().to_owned()),
                        }
                    }));
                }
                Err(error) => {
                    first_error.get_or_insert_with(|| error.clone());
                }
            }
        }
        if let (false, Some(error)) = (ran, first_error) {
            return Rendered::message(error);
        }
        render_hits(hits)
    }

    #[test]
    fn parallel_search_matches_serial_across_languages() {
        let dir = tempfile::tempdir().unwrap();
        let files = [
            ("a.rs", "struct ExecutorCapabilities { x: usize }\nfn f() { let x = ExecutorCapabilities { x: 1 }; }"),
            ("b.ts", "const value = foo(x); foo(y);\nconst result = x === y;"),
            ("c.tsx", "const view = <div>{foo(x)}</div>;"),
            ("d.py", "def greet(name):\n    return name\n"),
            ("e.go", "package main\nfunc check() bool { return true }\n"),
            ("f.md", "fn f() { let x = ExecutorCapabilities { x: 1 }; }"),
            ("nested/g.rs", "fn g() -> bool { true }"),
            ("z.html", "<DIV>Hello</DIV><div>Hello</div>"),
        ].into_iter().map(|(path, src)| {
            write(dir.path(), path, src);
            (path.to_owned(), src.to_owned())
        }).collect::<Vec<_>>();
        for (pattern, glob, expect_hit) in [
            ("ExecutorCapabilities { $$$FIELDS }", Some("*.rs"), true),
            ("foo($$$ARGS,)", Some("*.ts"), true),
            ("foo($A)", Some("*.tsx"), true),
            ("def $F($A):\n    return $A", Some("*.py"), true),
            ("func $NAME() bool { $$$ }", Some("*.go"), true),
            ("$A", None, true),
            ("$A === $B", Some("*.ts"), true),
            ("<DIV>Hello</DIV>", Some("*.html"), true),
            ("123+", Some("*.ts"), false),
            ("   ", None, false),
            ("const a = 1; const b = 2;", None, false),
            ("NO_MATCH", None, false),
            ("foo($A)", Some("["), false),
        ] {
            let expected = serial_search(&files, pattern, glob);
            if expect_hit {
                assert!(expected.matches > 0, "{pattern}: {}", expected.body);
            }
            assert_eq!(search_texts(&files, pattern, glob), expected, "{pattern}");
            assert_eq!(
                search(dir.path(), dir.path(), pattern, glob),
                expected,
                "{pattern}"
            );
        }
    }

    #[test]
    fn prefilter_only_uses_required_text() {
        for (pattern, lang, literal) in [
            (
                "ExecutorCapabilities { $$$FIELDS }",
                SupportLang::Rust,
                "ExecutorCapabilities",
            ),
            ("fn $NAME($$$) -> bool { $$$ }", SupportLang::Rust, "bool"),
            ("$A", SupportLang::TypeScript, ""),
            ("$A === $B", SupportLang::TypeScript, ""),
            ("123+", SupportLang::TypeScript, ""),
        ] {
            assert_eq!(
                CompiledPattern::new(pattern, lang).unwrap().literal,
                literal,
                "{pattern}"
            );
        }
    }

    #[test]
    fn store_selection_preserves_utf8_and_compile_error_precedence() {
        let files = [
            ("a.ts".to_owned(), b"const a = 1;".to_vec()),
            ("b.rs".to_owned(), vec![0xff]),
            ("c.txt".to_owned(), b"irrelevant".to_vec()),
            ("d.rs".to_owned(), b"fn d() {}".to_vec()),
        ];
        for (pattern, glob, expected_loads) in [
            ("fn $NAME() {}", None, vec!["b.rs", "d.rs"]),
            ("fn $NAME() {}", Some("b.rs"), vec!["b.rs"]),
            ("   ", None, vec!["a.ts", "b.rs", "d.rs"]),
            ("   ", Some("b.rs"), vec!["b.rs"]),
            ("   ", Some("*.txt"), vec![]),
        ] {
            let texts = files
                .iter()
                .filter_map(|(path, bytes)| {
                    String::from_utf8(bytes.clone())
                        .ok()
                        .map(|src| (path.clone(), src))
                })
                .collect::<Vec<_>>();
            let mut loaded = Vec::new();
            let rendered = search_loaded_entries(
                files.to_vec(),
                pattern,
                glob,
                |entry| entry.0.as_str(),
                |entries| {
                    loaded.extend(entries.iter().map(|entry| entry.0.clone()));
                    Ok(entries.to_vec())
                },
            )
            .unwrap();
            assert_eq!(rendered, serial_search(&texts, pattern, glob));
            assert_eq!(loaded, expected_loads);
        }
        let invalid_glob = search_loaded_entries(
            files.to_vec(),
            "fn $NAME() {}",
            Some("["),
            |entry| entry.0.as_str(),
            |_| panic!("an invalid glob must not load blobs"),
        );
        assert_eq!(invalid_glob.unwrap_err(), build_globset("[").unwrap_err());

        let fallback = search_loaded_entries(
            files[..2].to_vec(),
            "fn $NAME() {}",
            None,
            |entry| entry.0.as_str(),
            |entries| {
                if entries.len() > 1 {
                    return Err("aggregate limit".to_owned());
                }
                Ok(entries.to_vec())
            },
        );
        assert_eq!(fallback.unwrap_err(), "aggregate limit");
    }

    #[test]
    #[ignore = "repository-scale benchmark; set CAIRN_AST_BENCH_ROOT"]
    fn repository_ast_benchmark() {
        use std::time::Instant;

        let root = std::env::var_os("CAIRN_AST_BENCH_ROOT").unwrap();
        let root = Path::new(&root);
        assert!(root.join("src-tauri/os/cairn-symbols").is_dir());
        let files = source_files(root, root, None, &Unguarded)
            .into_iter()
            .filter_map(|(path, _)| {
                let src = fs::read_to_string(&path).ok()?;
                Some((relative(root, &path).to_string_lossy().into_owned(), src))
            })
            .collect::<Vec<_>>();
        let progress = std::env::var_os("CAIRN_BATCH_PROGRESS");
        eprintln!(
            "{} source files, {} Rayon workers",
            files.len(),
            rayon::current_num_threads()
        );
        for (pattern, glob) in [
            ("ExecutorCapabilities { $$$FIELDS }", Some("*.rs")),
            ("fn $NAME($$$) -> bool { $$$ }", Some("*.rs")),
            ("ExecutorCapabilities { $$$FIELDS }", None),
        ] {
            for round in 1..=3 {
                if let Some(progress) = &progress {
                    let _ = fs::write(
                        progress,
                        format!("AST benchmark, sample {round}: {pattern}"),
                    );
                }
                let start = Instant::now();
                let old = serial_search(&files, pattern, glob);
                let old_ms = start.elapsed().as_secs_f64() * 1000.0;
                let start = Instant::now();
                let new = search_texts(&files, pattern, glob);
                let new_ms = start.elapsed().as_secs_f64() * 1000.0;
                let start = Instant::now();
                let disk = search(root, root, pattern, glob);
                let disk_ms = start.elapsed().as_secs_f64() * 1000.0;
                assert_eq!(new, old);
                assert_eq!(disk, old);
                assert!(new.matches > 0);
                eprintln!("{pattern} {glob:?} sample {round}: {} hits / {} files; serial {old_ms:.1} ms, parallel {new_ms:.1} ms, filesystem {disk_ms:.1} ms", new.matches, new.files);
            }
        }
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
