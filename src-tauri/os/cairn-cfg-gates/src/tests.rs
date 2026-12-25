use super::*;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

fn crate_of(files: &[(&str, &str)]) -> BTreeMap<String, String> {
    files
        .iter()
        .map(|(path, source)| (path.to_string(), source.to_string()))
        .collect()
}

fn spans_in(files: &BTreeMap<String, String>, os: &str) -> Result<Vec<GatedSpan>, String> {
    gated_spans("lib.rs", os, &|path: &str| files.get(path).cloned())
}

fn selection(spans: &[GatedSpan]) -> Vec<String> {
    spans
        .iter()
        .filter(|span| span.selects_tests())
        .map(|span| {
            let kind = if span.kind == SpanKind::Module {
                "module"
            } else {
                "test"
            };
            format!("{kind}:{}", span.path)
        })
        .collect()
}

const FIXTURE: &[(&str, &str)] = &[
    (
        "lib.rs",
        r##"//! #[cfg(target_os = "macos")] mod in_a_doc_comment;
#[cfg(target_os = "macos")]
mod mac_only;
#[cfg(any(target_os = "macos", all(test, target_os = "linux")))]
pub mod shared;
#[path = "elsewhere/odd.rs"]
mod odd;
mod inline_parent {
    #[cfg(target_os = "macos")]
    #[tokio::test(flavor = "multi_thread")]
    async fn inline_gated() {}
    #[cfg(target_os = "macos")]
    fn gated_helper_not_a_test() {}
}
mod dir_mod;
const S: &str = "#[cfg(target_os = \"macos\")] mod in_a_string;";"##,
    ),
    ("mac_only.rs", "#[test] fn whole_module() {}"),
    (
        "shared.rs",
        r#"pub(crate) mod nested;
#[cfg(all(test, target_os = "macos"))]
mod mac_tests {
    #[test] fn t() { let _ = '{'; }
}
#[cfg(test)]
mod tests { #[test] fn everywhere() {} }"#,
    ),
    (
        "shared/nested.rs",
        "#![cfg(target_os = \"macos\")]\nuse std::fs;\n#[test] fn t() {}",
    ),
    (
        "elsewhere/odd.rs",
        r#"#[test]
#[cfg(target_os = "macos")]
fn gated_test() {}
#[cfg(not(target_os = "macos"))]
mod not_mac {}"#,
    ),
    ("dir_mod/mod.rs", "mod child;"),
    (
        "dir_mod/child.rs",
        "impl X { fn f() {} }\n#[cfg(target_os = \"macos\")]\nmod leaf { #[test] fn t() {} }",
    ),
];

#[test]
fn cfg_requires_os_holds_only_for_predicates_false_everywhere_but_the_os() {
    assert!(cfg_requires_os(r#"target_os = "macos""#, "macos"));
    assert!(cfg_requires_os(
        r#"all(test, target_os = "macos")"#,
        "macos"
    ));
    assert!(cfg_requires_os(
        r#"any(target_os = "macos", all(unix, target_os = "macos"))"#,
        "macos"
    ));
    assert!(!cfg_requires_os(
        r#"any(target_os = "macos", all(test, target_os = "linux"))"#,
        "macos"
    ));
    assert!(!cfg_requires_os(r#"not(target_os = "macos")"#, "macos"));
    assert!(!cfg_requires_os(r#"target_os = "linux""#, "macos"));
    assert!(!cfg_requires_os("unix", "macos"));
    assert!(!cfg_requires_os("any()", "macos"));
}

#[test]
fn windows_is_required_by_its_family_and_bare_name_but_never_by_unix_or_not() {
    assert!(cfg_requires_os("windows", "windows"));
    assert!(cfg_requires_os(r#"target_family = "windows""#, "windows"));
    assert!(cfg_requires_os(r#"target_os = "windows""#, "windows"));
    assert!(cfg_requires_os("all(test, windows)", "windows"));
    assert!(!cfg_requires_os("unix", "windows"));
    assert!(!cfg_requires_os("not(windows)", "windows"));
    assert!(!cfg_requires_os("any(windows, unix)", "windows"));
    assert!(!cfg_requires_os("windows", "macos"));
    assert!(!cfg_requires_os(r#"target_family = "unix""#, "macos"));
}

#[test]
fn the_walk_resolves_modules_as_rustc_does() {
    let files = crate_of(FIXTURE);
    assert_eq!(
        selection(&spans_in(&files, "macos").unwrap()),
        [
            "module:mac_only",
            "module:shared::nested",
            "module:shared::mac_tests",
            "test:odd::gated_test",
            "test:inline_parent::inline_gated",
            "module:dir_mod::child::leaf",
        ]
    );
}

#[test]
fn an_unconditional_module_whose_file_is_missing_is_refused() {
    let files = crate_of(&[("lib.rs", "mod gone;")]);
    let error = spans_in(&files, "macos").unwrap_err();
    assert!(error.contains("mod gone;"), "{error}");
}

#[test]
fn the_filterset_selects_modules_by_prefix_and_tests_by_name() {
    let files = crate_of(FIXTURE);
    let filterset = nextest_filterset(&spans_in(&files, "macos").unwrap());
    assert!(
        filterset.contains("test(/^shared::nested::/) | "),
        "{filterset}"
    );
    assert!(filterset.contains("test(=odd::gated_test)"), "{filterset}");
    assert!(
        !filterset.contains("gated_helper_not_a_test"),
        "{filterset}"
    );
    assert_eq!(nextest_filterset(&spans_in(&files, "windows").unwrap()), "");
}

#[test]
fn a_target_gated_at_its_root_selects_all_its_tests() {
    let files = crate_of(&[(
        "lib.rs",
        "#![cfg(target_os = \"macos\")]\n#[test]\nfn t() {}",
    )]);
    let spans = spans_in(&files, "macos").unwrap();
    assert_eq!(nextest_filterset(&spans), "all()");
}

#[test]
fn spans_cover_gated_items_impl_members_and_whole_module_files() {
    let files = crate_of(&[
        (
            "lib.rs",
            r#"mod plain;
#[cfg(target_os = "macos")]
mod mac;

fn neutral() {}

#[cfg(target_os = "macos")]
fn helper() {
    work();
}

impl Thing {
    fn everywhere() {}
    #[cfg(target_os = "macos")]
    pub(crate) fn on_mac(&self) {
        work();
    }
}

#[cfg(windows)]
use std::os::windows::fs::MetadataExt;

#[cfg(all(test, target_os = "macos"))]
mod inline_tests {
    #[test]
    fn t() {}
}"#,
        ),
        ("plain.rs", "pub fn p() {}"),
        ("mac.rs", "mod deeper;\npub fn m() {}"),
        ("mac/deeper.rs", "pub fn d() {}"),
    ]);
    let spans = spans_in(&files, "macos").unwrap();
    let summary: Vec<_> = spans
        .iter()
        .map(|span| {
            (
                span.kind,
                span.path.as_str(),
                span.start_line,
                span.end_line,
                span.contains_tests,
            )
        })
        .collect();
    assert_eq!(
        summary,
        [
            (SpanKind::Module, "mac", 2, 3, false),
            (SpanKind::Item, "helper", 7, 10, false),
            (SpanKind::Item, "on_mac", 14, 17, false),
            (SpanKind::Module, "inline_tests", 23, 27, true),
        ]
    );
    assert_eq!(spans[0].files, ["mac.rs", "mac/deeper.rs"]);
    assert!(spans[0].covers("mac/deeper.rs", 1));
    assert!(spans[1].covers("lib.rs", 8));
    assert!(!spans.iter().any(|span| span.covers("lib.rs", 5)));
    assert!(!spans.iter().any(|span| span.covers("plain.rs", 1)));

    let windows = spans_in(&files, "windows").unwrap();
    assert_eq!(windows.len(), 1);
    assert_eq!(
        (windows[0].kind, windows[0].start_line, windows[0].end_line),
        (SpanKind::Item, 20, 21)
    );
}

#[test]
fn an_inner_cfg_gates_its_whole_file_and_what_lies_beneath() {
    let files = crate_of(&[
        ("lib.rs", "mod platform;"),
        (
            "platform.rs",
            "#![cfg(target_os = \"macos\")]\nmod sub;\n\nfn x() {}",
        ),
        ("platform/sub.rs", "#[test]\nfn t() {}"),
    ]);
    let spans = spans_in(&files, "macos").unwrap();
    assert_eq!(spans.len(), 1);
    let span = &spans[0];
    assert_eq!(
        (
            span.kind,
            span.path.as_str(),
            span.start_line,
            span.end_line
        ),
        (SpanKind::Module, "platform", 1, 4)
    );
    assert_eq!(span.files, ["platform.rs", "platform/sub.rs"]);
    assert!(span.contains_tests);
}

// WHY: Preserve line positions for the coverage comparison without scanning embedded Rust fixtures.
fn blank_rust_comments(src: &str) -> String {
    let bytes = src.as_bytes();
    let n = bytes.len();
    let mut out = bytes.to_vec();
    let blank = |out: &mut Vec<u8>, from: usize, to: usize| {
        for byte in &mut out[from..to] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
    };
    let blank_source = |out: &mut Vec<u8>, from: usize, to: usize| {
        let body = &src[from..to];
        if body.contains("#[") || body.contains("#![") || body.contains('\n') {
            blank(out, from, to);
        }
    };
    let mut i = 0;
    while i < n {
        let c = bytes[i];
        let next = bytes.get(i + 1).copied();
        if c == b'/' && next == Some(b'/') {
            let end = src[i..].find('\n').map_or(n, |eol| i + eol);
            blank(&mut out, i, end);
            i = end;
        } else if c == b'/' && next == Some(b'*') {
            let mut depth = 1;
            let mut j = i + 2;
            while j < n && depth > 0 {
                if bytes[j] == b'/' && bytes.get(j + 1) == Some(&b'*') {
                    depth += 1;
                    j += 2;
                } else if bytes[j] == b'*' && bytes.get(j + 1) == Some(&b'/') {
                    depth -= 1;
                    j += 2;
                } else {
                    j += 1;
                }
            }
            let j = j.min(n);
            blank(&mut out, i, j);
            i = j;
        } else if c == b'r'
            && matches!(next, Some(b'"' | b'#'))
            && !(i > 0 && (bytes[i - 1].is_ascii_alphanumeric() || bytes[i - 1] == b'_'))
            && {
                let hashes = bytes[i + 1..].iter().take_while(|b| **b == b'#').count();
                bytes.get(i + 1 + hashes) == Some(&b'"')
            }
        {
            let hashes = bytes[i + 1..].iter().take_while(|b| **b == b'#').count();
            let close = format!("\"{}", "#".repeat(hashes));
            let start = i + 2 + hashes;
            let end = src[start..].find(&close).map_or(n, |end| start + end);
            blank_source(&mut out, start, end);
            i = (end + close.len()).min(n);
        } else if c == b'"' {
            let mut j = i + 1;
            while j < n && bytes[j] != b'"' {
                j += if bytes[j] == b'\\' { 2 } else { 1 };
            }
            let j = j.min(n);
            blank_source(&mut out, i + 1, j);
            i = j + 1;
        } else if c == b'\'' {
            i += super::char_literal(src, i).unwrap_or(1);
        } else {
            i += 1;
        }
    }
    String::from_utf8(out).expect("only ASCII bytes outside comments were kept")
}

const ATTRIBUTE: &str = r"#!?\[((?:[^\[\]]|\[[^\]]*\])*)\]";
const DECLARATION: &str = r"((?:#\[(?:[^\[\]]|\[[^\]]*\])*\]\s*)+)(?:pub(?:\([^)]*\))?\s+)?(?:(?:async|const|unsafe)\s+)*(mod|fn)\s+(\w+)";
const INNER_CFG: &str = r"#!\[cfg\(((?:[^\[\]]|\[[^\]]*\])*)\)\]";

fn line_at(text: &str, index: usize) -> usize {
    text[..index].matches('\n').count() + 1
}

fn gated_declarations(file: &str, source: &str, os: &str) -> Vec<(String, String)> {
    let attribute = regex::Regex::new(ATTRIBUTE).unwrap();
    let declaration = regex::Regex::new(DECLARATION).unwrap();
    let inner_cfg = regex::Regex::new(INNER_CFG).unwrap();
    let cfg = regex::Regex::new(r"(?s)^cfg\((.*)\)$").unwrap();
    let test = regex::Regex::new(r"^(\w+::)*test(\(|$)").unwrap();
    let text = blank_rust_comments(source);
    let mut found = Vec::new();
    for m in inner_cfg.captures_iter(&text) {
        if cfg_requires_os(&m[1], os) {
            let at = m.get(0).unwrap().start();
            found.push((
                format!("{file}:{}", line_at(&text, at)),
                "#![cfg] module".to_string(),
            ));
        }
    }
    for m in declaration.captures_iter(&text) {
        let attributes: Vec<String> = attribute
            .captures_iter(&m[1])
            .map(|a| a[1].trim().to_string())
            .collect();
        let requires = |a: &String| cfg.captures(a).is_some_and(|c| cfg_requires_os(&c[1], os));
        if !attributes.iter().any(requires) {
            continue;
        }
        if &m[2] == "fn" && !attributes.iter().any(|a| test.is_match(a)) {
            continue;
        }
        let item = m.get(0).unwrap().start() + m[1].len();
        found.push((
            format!("{file}:{}", line_at(&text, item)),
            format!("{} {}", &m[2], &m[3]),
        ));
    }
    found
}

fn nominal_module(file: &str) -> String {
    let stem = file
        .strip_suffix("/mod.rs")
        .or_else(|| file.strip_suffix(".rs"))
        .unwrap_or(file);
    stem.replace('/', "::")
}

fn coverage_findings(
    files: &BTreeMap<String, String>,
    os: &str,
    selection: &[GatedSpan],
    walked: &BTreeSet<String>,
) -> Vec<String> {
    let selected: BTreeMap<String, &GatedSpan> = selection
        .iter()
        .filter(|span| span.selects_tests())
        .map(|span| (format!("{}:{}", span.file, span.line), span))
        .collect();
    let gated_modules: Vec<&str> = selection
        .iter()
        .filter(|span| span.kind == SpanKind::Module)
        .map(|span| span.path.as_str())
        .collect();
    let inside_gated = |file: &str| {
        let nominal = nominal_module(file);
        gated_modules
            .iter()
            .any(|m| nominal == *m || nominal.starts_with(&format!("{m}::")))
    };
    let mut findings = Vec::new();
    let mut declared = BTreeSet::new();
    for (file, source) in files {
        for (key, label) in gated_declarations(file, source, os) {
            declared.insert(key.clone());
            if selected.contains_key(&key) || (!walked.contains(file) && inside_gated(file)) {
                continue;
            }
            findings.push(format!(
                "uncovered: {label} at {key} requires target_os = \"{os}\" and is not selected"
            ));
        }
    }
    for (key, span) in &selected {
        if !declared.contains(key) {
            findings.push(format!(
                "stale: {:?} {} names no gated declaration at {key}",
                span.kind, span.path
            ));
        }
    }
    findings
}

fn walked_selection(
    root: &str,
    files: &BTreeMap<String, String>,
    os: &str,
) -> (Vec<GatedSpan>, BTreeSet<String>) {
    walked_selection_with(root, &mut files.clone(), os, &|_| None)
}

fn walked_selection_on_disk(
    dir: &std::path::Path,
    root: &str,
    files: &mut BTreeMap<String, String>,
    os: &str,
) -> (Vec<GatedSpan>, BTreeSet<String>) {
    walked_selection_with(root, files, os, &|path| {
        std::fs::read_to_string(dir.join(path)).ok()
    })
}

fn walked_selection_with(
    root: &str,
    files: &mut BTreeMap<String, String>,
    os: &str,
    external: &dyn Fn(&str) -> Option<String>,
) -> (Vec<GatedSpan>, BTreeSet<String>) {
    let read = Mutex::new(BTreeSet::new());
    let loaded = Mutex::new(BTreeMap::new());
    let spans = gated_spans(root, os, &|path: &str| {
        let source = files.get(path).cloned().or_else(|| {
            let source = external(path)?;
            loaded
                .lock()
                .unwrap()
                .insert(path.to_string(), source.clone());
            Some(source)
        });
        if source.is_some() {
            read.lock().unwrap().insert(path.to_string());
        }
        source
    })
    .unwrap();
    files.extend(loaded.into_inner().unwrap());
    let mut walked = read.into_inner().unwrap();
    for span in &spans {
        for file in &span.files {
            walked.remove(file);
        }
    }
    (spans, walked)
}

#[test]
fn the_audit_passes_the_fixtures_own_selection() {
    let files = crate_of(FIXTURE);
    let (spans, walked) = walked_selection("lib.rs", &files, "macos");
    assert_eq!(
        coverage_findings(&files, "macos", &spans, &walked),
        Vec::<String>::new()
    );
}

#[test]
fn the_audit_names_a_missed_module_and_a_vanished_entry() {
    let mut files = crate_of(FIXTURE);
    files
        .get_mut("lib.rs")
        .unwrap()
        .push_str("\nsome_macro! {\n    #[cfg(target_os = \"macos\")]\n    mod hidden;\n}");
    let (spans, walked) = walked_selection("lib.rs", &files, "macos");
    let mut selection: Vec<GatedSpan> = spans
        .into_iter()
        .filter(|span| span.path != "dir_mod::child::leaf")
        .collect();
    let mut vanished = selection[0].clone();
    vanished.path = "gone".into();
    vanished.file = "lib.rs".into();
    vanished.line = 1;
    selection.push(vanished);
    assert_eq!(
        coverage_findings(&files, "macos", &selection, &walked),
        [
            "uncovered: mod leaf at dir_mod/child.rs:3 requires target_os = \"macos\" and is not selected",
            "uncovered: mod hidden at lib.rs:19 requires target_os = \"macos\" and is not selected",
            "stale: Module gone names no gated declaration at lib.rs:1",
        ]
    );
}

#[test]
fn the_audit_covers_a_path_module_outside_the_preloaded_tree() {
    let mut files = crate_of(&[("main.rs", "#[path = \"../external.rs\"]\nmod external;\n")]);
    let external = |path: &str| {
        (path == "../external.rs").then(|| {
            [
                "#[cfg(target_os = \"macos\")]",
                "#[test]",
                "fn gated() {}",
                "some_macro! {",
                "    #[cfg(target_os = \"macos\")]",
                "    mod hidden;",
                "}",
            ]
            .join("\n")
        })
    };
    let (spans, walked) = walked_selection_with("main.rs", &mut files, "macos", &external);
    assert_eq!(selection(&spans), ["test:external::gated"]);
    assert!(files.contains_key("../external.rs"));
    assert_eq!(
        coverage_findings(&files, "macos", &spans, &walked),
        ["uncovered: mod hidden at ../external.rs:6 requires target_os = \"macos\" and is not selected"]
    );
}

fn read_tree(root: &std::path::Path) -> BTreeMap<String, String> {
    let mut files = BTreeMap::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(dir) = pending.pop() {
        for entry in std::fs::read_dir(&dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_dir() {
                pending.push(path);
            } else if path.extension().is_some_and(|ext| ext == "rs") {
                let rel = path
                    .strip_prefix(root)
                    .unwrap()
                    .to_string_lossy()
                    .replace('\\', "/");
                files.insert(rel, std::fs::read_to_string(&path).unwrap());
            }
        }
    }
    files
}

#[test]
fn cairn_cores_macos_gated_tests_are_found_and_nothing_gated_is_missed() {
    let src = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../cairn-core/src");
    let mut files = read_tree(&src);
    let (spans, walked) = walked_selection_on_disk(&src, "lib.rs", &mut files, "macos");
    let selected = selection(&spans);
    assert!(selected.contains(&"module:rebuilds::consumer".to_string()));
    assert!(!selected.iter().any(|entry| entry == "module:rebuilds"));
    assert_eq!(
        coverage_findings(&files, "macos", &spans, &walked),
        Vec::<String>::new()
    );
}

#[test]
fn cairn_cores_integration_targets_miss_no_macos_gated_test() {
    let tests = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../cairn-core/tests");
    let mut targets = 0;
    for entry in std::fs::read_dir(&tests).unwrap() {
        let dir = entry.unwrap().path();
        if !dir.join("main.rs").is_file() {
            continue;
        }
        targets += 1;
        let mut files = read_tree(&dir);
        let (spans, walked) = walked_selection_on_disk(&dir, "main.rs", &mut files, "macos");
        assert_eq!(
            coverage_findings(&files, "macos", &spans, &walked),
            Vec::<String>::new(),
            "{}",
            dir.display()
        );
    }
    assert!(targets > 0);
}

const PLATFORM_FILE: &str = r#"use std::path::Path;

pub fn shared() -> u32 {
    1
}

#[cfg(windows)]
fn windows_only() -> u32 {
    2
}

#[cfg(not(windows))]
fn elsewhere() -> u32 {
    3
}

#[cfg_attr(target_os = "macos", ignore)]
#[test]
fn sometimes_ignored() {
    assert_eq!(shared(), 1);
}

pub fn body() -> bool {
    let on = cfg!(target_os = "linux");
    on
}

#[cfg(target_os = "linux")]
mod linux_only;
"#;

fn touched(edit: &str, with: &str, os: &str) -> Result<bool, String> {
    assert!(PLATFORM_FILE.contains(edit), "{edit}");
    let edited = PLATFORM_FILE.replacen(edit, with, 1);
    changes_touch_os(Some(PLATFORM_FILE), Some(&edited), os)
}

#[test]
fn an_edit_inside_a_windows_item_touches_windows_only() {
    assert_eq!(touched("    2\n", "    20\n", "windows"), Ok(true));
    assert_eq!(touched("    2\n", "    20\n", "macos"), Ok(false));
}

#[test]
fn removing_a_negated_gate_touches_the_platform_it_named() {
    assert_eq!(touched("#[cfg(not(windows))]\n", "", "windows"), Ok(true));
    assert_eq!(touched("    3\n", "    30\n", "windows"), Ok(false));
}

#[test]
fn a_cfg_attr_item_is_touched_on_the_platform_its_condition_names() {
    let edit = ("assert_eq!(shared(), 1);", "assert_eq!(shared(), 2);");
    assert_eq!(touched(edit.0, edit.1, "macos"), Ok(true));
    assert_eq!(touched(edit.0, edit.1, "windows"), Ok(false));
}

#[test]
fn a_cfg_macro_added_in_a_function_body_is_found() {
    assert_eq!(
        touched("    on\n", "    on && cfg!(windows)\n", "windows"),
        Ok(true)
    );
}

#[test]
fn ungated_and_linux_only_edits_trigger_no_other_platform() {
    for os in ["windows", "macos"] {
        assert_eq!(touched("    1\n", "    10\n", os), Ok(false), "{os}");
        assert_eq!(
            touched("mod linux_only;", "mod linux_specific;", os),
            Ok(false),
            "{os}"
        );
        assert_eq!(
            touched(
                "cfg!(target_os = \"linux\")",
                "cfg!(target_os = \"linux\") && true",
                os
            ),
            Ok(false),
            "{os}"
        );
    }
    assert_eq!(
        changes_touch_os(Some(PLATFORM_FILE), Some(PLATFORM_FILE), "windows"),
        Ok(false)
    );
}

#[test]
fn deleting_or_adding_a_file_with_gated_code_touches_its_platform() {
    assert_eq!(
        changes_touch_os(Some(PLATFORM_FILE), None, "windows"),
        Ok(true)
    );
    assert_eq!(
        changes_touch_os(None, Some(PLATFORM_FILE), "macos"),
        Ok(true)
    );
    assert_eq!(
        changes_touch_os(None, Some("pub fn plain() {}\n"), "windows"),
        Ok(false)
    );
}

#[test]
fn an_unbalanced_side_is_an_error() {
    assert!(touched("    1\n}\n", "    1\n", "windows").is_err());
}

#[test]
fn explicit_module_paths_keep_repository_escapes_and_roots() {
    let root = "os/first/tests/boundary.rs";
    for (target, expected) in [
        ("../../other/tests/helper.rs", "os/other/tests/helper.rs"),
        ("../../../../helper.rs", "../helper.rs"),
        ("/helper.rs", "/helper.rs"),
        (r"\helper.rs", r"\helper.rs"),
        ("C:/helper.rs", "C:/helper.rs"),
        ("C:helper.rs", "C:helper.rs"),
    ] {
        let source = format!("#[path = r\"{target}\"]\nmod helper;");
        let read = |path: &str| match path {
            path if path == root => Some(source.clone()),
            path if path == expected => Some(String::new()),
            _ => panic!("unexpected module request: {path}"),
        };
        gated_spans(root, "windows", &read).unwrap();
    }
}
