//! Every function that plans a write into a project's library layer reaches
//! the reviewed-branch guard.
//!
//! `Orchestrator::project_write` hands back the place a project library write
//! lands, which for an in-tree project is the live checkout. The guard
//! (`ensure_project_config_write_allowed`, applied to the plan's
//! `reviewed_checkout`) is what keeps an agent from writing a versioned
//! checkout's `.cairn/` directly, and it is called by each writer rather than
//! by the plan. So this scans the crate's source: a function that calls
//! `project_write(` must name the guard itself, or call a function in the same
//! file that does. It checks reachability, not order; the invoke-route tests
//! check that a refused write leaves the checkout unchanged.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

/// Text whose presence in a body means it reaches the guard: the plan's
/// guarded checkout, or the guard function under any of its names.
const GUARD_TOKENS: &[&str] = &["reviewed_checkout", "_write_allowed("];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

fn is_ident(byte: u8) -> bool {
    byte.is_ascii_alphanumeric() || byte == b'_'
}

fn find(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack
        .windows(needle.len())
        .position(|window| window == needle)
}

/// The byte length of a raw string literal (`r".."`, `r#".."#`, `br".."`)
/// starting at `i`, if one does.
fn raw_string_len(bytes: &[u8], i: usize) -> Option<usize> {
    if i > 0 && is_ident(bytes[i - 1]) {
        return None;
    }
    let mut j = i;
    if bytes.get(j) == Some(&b'b') {
        j += 1;
    }
    if bytes.get(j) != Some(&b'r') {
        return None;
    }
    j += 1;
    let hashes = bytes[j..].iter().take_while(|&&b| b == b'#').count();
    j += hashes;
    if bytes.get(j) != Some(&b'"') {
        return None;
    }
    let mut close = vec![b'"'];
    close.extend(std::iter::repeat_n(b'#', hashes));
    let body = find(&bytes[j + 1..], &close)?;
    Some(j + 1 + body + close.len() - i)
}

/// The byte length of a char literal starting at the `'` at `i`, or `None`
/// for a lifetime.
fn char_literal_len(source: &str, i: usize) -> Option<usize> {
    let rest = &source[i + 1..];
    if let Some(escaped) = rest.strip_prefix('\\') {
        return escaped.get(1..)?.find('\'').map(|p| p + 4);
    }
    let ch = rest.chars().next()?;
    rest[ch.len_utf8()..]
        .starts_with('\'')
        .then(|| ch.len_utf8() + 2)
}

/// `source` with comments and string and char literals blanked to spaces, so
/// their braces neither nest nor close and their words never match.
fn code_only(source: &str) -> String {
    let bytes = source.as_bytes();
    let mut out = bytes.to_vec();
    let mut i = 0;
    while i < bytes.len() {
        let rest = &bytes[i..];
        let end = if rest.starts_with(b"//") {
            i + rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len())
        } else if rest.starts_with(b"/*") {
            i + 2 + find(&rest[2..], b"*/").map_or(rest.len() - 2, |p| p + 2)
        } else if let Some(len) = raw_string_len(bytes, i) {
            i + len
        } else if bytes[i] == b'"' {
            let mut j = i + 1;
            while j < bytes.len() && bytes[j] != b'"' {
                j += if bytes[j] == b'\\' { 2 } else { 1 };
            }
            j + 1
        } else if bytes[i] == b'\'' {
            char_literal_len(source, i).map_or(i + 1, |len| i + len)
        } else {
            i += 1;
            continue;
        };
        let end = end.min(bytes.len());
        for byte in &mut out[i..end] {
            if *byte != b'\n' {
                *byte = b' ';
            }
        }
        i = end;
    }
    String::from_utf8(out).expect("blanking replaces whole literals and comments")
}

/// Each `fn` with a body in `code`, as its name and its braced body.
fn functions(code: &str) -> Vec<(String, &str)> {
    let fn_name = regex::Regex::new(r"\bfn\s+([A-Za-z_][A-Za-z0-9_]*)").unwrap();
    let bytes = code.as_bytes();
    let mut found = Vec::new();
    for caps in fn_name.captures_iter(code) {
        let start = caps.get(0).unwrap().end();
        // The body opens at the first `{` outside the signature's parentheses
        // and brackets; a `;` there first means a declaration with no body.
        let mut depth = 0i32;
        let mut open = None;
        for (k, &b) in bytes[start..].iter().enumerate() {
            match b {
                b'(' | b'[' => depth += 1,
                b')' | b']' => depth -= 1,
                b';' if depth == 0 => break,
                b'{' if depth == 0 => {
                    open = Some(start + k);
                    break;
                }
                _ => {}
            }
        }
        let Some(open) = open else { continue };
        let mut braces = 0i32;
        let close = bytes[open..].iter().position(|&b| {
            match b {
                b'{' => braces += 1,
                b'}' => braces -= 1,
                _ => {}
            }
            braces == 0
        });
        if let Some(close) = close {
            found.push((caps[1].to_string(), &code[open..=open + close]));
        }
    }
    found
}

/// Whether `body` calls `name` (as a function or a method).
fn calls(body: &str, name: &str) -> bool {
    body.match_indices(name).any(|(at, _)| {
        let before = at.checked_sub(1).map(|p| body.as_bytes()[p]);
        !before.is_some_and(is_ident) && body[at + name.len()..].starts_with('(')
    })
}

/// How many functions in `source` plan a project library write, and the names
/// of those that never reach the guard.
fn unguarded_planners(source: &str) -> (usize, Vec<String>) {
    let code = code_only(source);
    let fns = functions(&code);
    let names_guard = |body: &str| GUARD_TOKENS.iter().any(|token| body.contains(token));
    let guards: Vec<&str> = fns
        .iter()
        .filter(|(_, body)| names_guard(body))
        .map(|(name, _)| name.as_str())
        .collect();
    let planners: Vec<&(String, &str)> = fns
        .iter()
        .filter(|(name, body)| name != "project_write" && calls(body, "project_write"))
        .collect();
    let unguarded = planners
        .iter()
        .filter(|(_, body)| !names_guard(body) && !guards.iter().any(|g| calls(body, g)))
        .map(|(name, _)| name.clone())
        .collect();
    (planners.len(), unguarded)
}

#[test]
fn a_planner_that_never_reaches_the_guard_is_named() {
    let source = r#"
        fn guarded(&self) {
            let p = self.project_write(id, None)?;
            ensure_project_config_write_allowed(p.reviewed_checkout())?;
        }
        fn through_helper(&self) { let p = self.project_write(id, None)?; self.save(p) }
        fn save(&self, p: ProjectWrite) {
            let _ = "}";
            ensure_project_config_write_allowed(p.reviewed_checkout());
        }
        fn unguarded(&self, _: [u8; 2]) {
            let c = '{';
            let p = self.project_write(id, None)?; // reviewed_checkout
            write(p.project_path(), "reviewed_checkout")
        }
    "#;
    assert_eq!(
        unguarded_planners(source),
        (3, vec!["unguarded".to_string()])
    );
}

#[test]
fn every_project_library_write_plan_reaches_the_reviewed_branch_guard() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    let mut files = Vec::new();
    rust_files(&root, &mut files);
    let mut planners = 0;
    let mut unguarded = BTreeMap::new();
    for file in files {
        let name = file.file_name().unwrap().to_string_lossy();
        if name == "tests.rs" || name.ends_with("_tests.rs") {
            continue;
        }
        let (count, missing) = unguarded_planners(&std::fs::read_to_string(&file).unwrap());
        planners += count;
        if !missing.is_empty() {
            let relative = file.strip_prefix(&root).unwrap().display().to_string();
            unguarded.insert(relative, missing);
        }
    }
    // Create, update, save-as-layer, delete and copy of a library item, the
    // recipe duplicate and import, and the skill package install.
    assert!(
        planners >= 8,
        "the scan found {planners} functions calling project_write; it has stopped seeing them"
    );
    assert!(
        unguarded.is_empty(),
        "these functions plan a project library write without reaching \
         ensure_project_config_write_allowed (directly, through the plan's \
         reviewed_checkout, or through a guarded function in the same file): \
         {unguarded:?}"
    );
}
