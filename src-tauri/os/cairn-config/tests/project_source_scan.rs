//! Keeps project path spelling in project_source, rather than scattered readers.
use std::path::{Path, PathBuf};

struct Exemption {
    file: &'static str,
    needle: &'static str,
    reason: &'static str,
    follow_up: &'static str,
}
const EXEMPTION_CAP: usize = 6;
const EXEMPTIONS: &[Exemption] = &[
    Exemption {
        file: "cairn-transport/src/state.rs",
        needle: ".join(\".cairn\")",
        reason: "legacy OS-home agent residences",
        follow_up: "cairn://p/cairn/7026",
    },
    Exemption {
        file: "os/cairn-config/src/settings.rs",
        needle: "home.join(\".cairn\").join(\"worktrees\")",
        reason: "documented OS-home worktrees template",
        follow_up: "cairn://p/cairn/7026",
    },
    Exemption {
        file: "os/cairn-common/src/executor_paths.rs",
        needle: "user_home.join(\".cairn\")",
        reason: "SSH peer OS-home inference directory",
        follow_up: "cairn://p/cairn/8595",
    },
    Exemption {
        file: "os/cairn-cell/src/lib.rs",
        needle: "entry == \".cairn/\"",
        reason: "populate skip rule in the dependency-independent cell crate",
        follow_up: "cairn://p/cairn/8580",
    },
];
fn src_tauri() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .canonicalize()
        .expect("workspace root resolves from manifest")
}
fn is_test_path(relative: &Path) -> bool {
    relative.components().any(|component| {
        matches!(
            component.as_os_str().to_str(),
            Some("tests" | "examples" | "benches" | "target")
        )
    }) || relative
        .file_stem()
        .and_then(|stem| stem.to_str())
        .is_some_and(|stem| {
            stem == "tests"
                || stem == "testing"
                || stem == "test_support"
                || stem.ends_with("_tests")
                || stem.starts_with("test_")
        })
}

fn rust_files(root: &Path, directory: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(directory) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        let Ok(kind) = entry.file_type() else {
            continue;
        };
        let relative = path.strip_prefix(root).unwrap_or(&path);
        if kind.is_dir() {
            if !matches!(
                entry.file_name().to_str(),
                Some("target" | "node_modules" | ".git")
            ) {
                rust_files(root, &path, out);
            }
        } else if path.extension().is_some_and(|ext| ext == "rs") && !is_test_path(relative) {
            out.push(path);
        }
    }
}

/// Test-only items are gated `#[cfg(test)]`, or
/// `#[cfg(any(test, feature = "test-utils"))]`: a crate's fixtures shared with
/// its dependents' tests.
fn is_test_cfg(line: &str) -> bool {
    matches!(
        line,
        "#[cfg(test)]" | "#[cfg(any(test, feature = \"test-utils\"))]"
    )
}

/// The name a `mod name;` declaration gives its out-of-line module, if `line`
/// is one.
fn out_of_line_module(line: &str) -> Option<&str> {
    let (visibility, rest) = line.split_once("mod ")?;
    let visibility = visibility.trim();
    if !(visibility.is_empty() || visibility.starts_with("pub")) {
        return None;
    }
    let name = rest.strip_suffix(';')?.trim();
    (!name.is_empty() && name.chars().all(|c| c.is_alphanumeric() || c == '_')).then_some(name)
}

/// The files and directories an out-of-line module declared under a test-only
/// `cfg` compiles from: `name.rs` and everything under `name/`, beside the
/// declaring file when it is a `mod.rs`, `lib.rs` or `main.rs`, and in the
/// directory named for it otherwise.
fn test_only_module_paths(files: &[(PathBuf, String)]) -> Vec<PathBuf> {
    let mut paths = Vec::new();
    for (path, source) in files {
        let (Some(parent), Some(stem)) = (path.parent(), path.file_stem()) else {
            continue;
        };
        let directory = if matches!(stem.to_str(), Some("mod" | "lib" | "main")) {
            parent.to_path_buf()
        } else {
            parent.join(stem)
        };
        let mut gated = false;
        for line in source.lines().map(str::trim) {
            if is_test_cfg(line) {
                gated = true;
            } else if !line.starts_with("#[") {
                if let Some(name) = out_of_line_module(line).filter(|_| gated) {
                    paths.push(directory.join(format!("{name}.rs")));
                    paths.push(directory.join(name));
                }
                gated = false;
            }
        }
    }
    paths
}

/// A source file's lines with each test-only item's body blanked, so line numbers
/// still match the file. Braces are counted naively, which a
/// brace inside a string literal can mislead; the cost is a missed line, never
/// a false refusal of production code outside a test module.
fn production_lines(source: &str) -> Vec<&str> {
    let mut lines = source.lines().collect::<Vec<_>>();
    let mut index = 0;
    while index < lines.len() {
        if !is_test_cfg(lines[index].trim()) {
            index += 1;
            continue;
        }
        let Some(module) = (index + 1..lines.len()).find(|&next| {
            let text = lines[next].trim();
            !text.is_empty() && !text.starts_with("#[")
        }) else {
            break;
        };
        let mut depth = 0_i64;
        let mut opened = false;
        let mut end = module;
        for (at, line) in lines.iter().enumerate().skip(module) {
            opened |= line.contains('{');
            depth += line.matches('{').count() as i64 - line.matches('}').count() as i64;
            end = at;
            if (opened && depth <= 0) || (!opened && line.trim_end().ends_with(';')) {
                break;
            }
        }
        for line in &mut lines[index..=end] {
            *line = "";
        }
        index = end + 1;
    }
    lines
}

#[derive(Debug)]
struct Finding {
    file: String,
    line: usize,
    text: String,
}

fn scan_file(relative: &str, source: &str, findings: &mut Vec<Finding>) {
    if relative == "os/cairn-config/src/project_source.rs" {
        return;
    }
    let lines = production_lines(source);
    let code = lines.join("\n");
    let bytes = code.as_bytes();
    let mut offsets = Vec::with_capacity(lines.len());
    let mut offset = 0;
    for line in &lines {
        offsets.push(offset);
        offset += line.len() + 1;
    }
    let mut refused = vec![false; lines.len()];
    let mut block_depth = 0usize;
    let mut at = 0;
    while at < bytes.len() {
        if bytes[at..].starts_with(b"/*") {
            block_depth += 1;
            at += 2;
            continue;
        }
        if block_depth > 0 {
            if bytes[at..].starts_with(b"*/") {
                block_depth -= 1;
                at += 2;
            } else {
                at += 1;
            }
            continue;
        }
        if bytes[at..].starts_with(b"//") {
            while at < bytes.len() && bytes[at] != b'\n' {
                at += 1;
            }
            continue;
        }
        // A quote character is not the opening of a string token. Lifetimes
        // have no closing apostrophe and remain ordinary code.
        if bytes[at] == b'\'' {
            let mut end = at + 1;
            if bytes.get(end) == Some(&b'\\') {
                end += 1;
                while end < bytes.len() && !matches!(bytes[end], b'\'' | b'\n') {
                    end += 1;
                }
            } else if let Some(character) = code[end..].chars().next() {
                end += character.len_utf8();
            }
            if bytes.get(end) == Some(&b'\'') {
                at = end + 1;
                continue;
            }
        }
        let token = at;
        let mut quote = at;
        let raw = bytes[at] == b'r';
        if raw {
            quote += 1;
            while quote < bytes.len() && bytes[quote] == b'#' {
                quote += 1;
            }
        }
        if bytes.get(quote) != Some(&b'"') {
            at += 1;
            continue;
        }
        let hashes = if raw { quote - token - 1 } else { 0 };
        let start = quote + 1;
        at = start;
        // Consume the whole token, including newlines and embedded quotes in raw
        // strings. Its opening content determines R3, not each physical line.
        while at < bytes.len() {
            if !raw && bytes[at] == b'\\' {
                at = (at + 2).min(bytes.len());
                continue;
            }
            if bytes[at] == b'"'
                && (!raw
                    || bytes
                        .get(at + 1..at + 1 + hashes)
                        .is_some_and(|tail| tail.iter().all(|byte| *byte == b'#')))
            {
                break;
            }
            at += 1;
        }
        let literal = &code[start..at];
        // Only a bounded constructor suffix is relevant, even in very large files.
        let suffix = code[..token]
            .chars()
            .rev()
            .filter(|c| !c.is_whitespace())
            .take(32)
            .collect::<Vec<_>>();
        let compact = suffix.into_iter().rev().collect::<String>();
        let path_constructor = [".join(", "Path::new(", "PathBuf::from("]
            .iter()
            .any(|prefix| compact.ends_with(prefix));
        if literal.starts_with(".cairn/") || (literal == ".cairn" && path_constructor) {
            let index = offsets.partition_point(|offset| *offset <= token) - 1;
            refused[index] = true;
        }
        at = (at + 1 + hashes).min(bytes.len());
    }
    for (index, line) in lines.iter().enumerate() {
        if refused[index] {
            findings.push(Finding {
                file: relative.to_string(),
                line: index + 1,
                text: line.trim().to_string(),
            });
        }
    }
}

#[test]
fn project_paths_are_named_only_by_project_source() {
    assert!(EXEMPTIONS.len() <= EXEMPTION_CAP);
    for e in EXEMPTIONS {
        assert!(!e.reason.is_empty());
        assert!(
            e.follow_up.starts_with("cairn://p/cairn/")
                && e.follow_up
                    .rsplit('/')
                    .next()
                    .unwrap()
                    .parse::<u64>()
                    .is_ok()
        );
    }
    let root = src_tauri();
    let mut files = Vec::new();
    rust_files(&root, &root, &mut files);
    assert!(
        files.len() > 500,
        "scan visited only {} Rust files",
        files.len()
    );
    let sources = files
        .into_iter()
        .map(|path| {
            let source = std::fs::read_to_string(&path).expect("read source file");
            (path, source)
        })
        .collect::<Vec<_>>();
    let test_only = test_only_module_paths(&sources);
    let mut findings = Vec::new();
    for (path, source) in &sources {
        if path
            .ancestors()
            .any(|ancestor| test_only.iter().any(|gated| gated == ancestor))
        {
            continue;
        }
        let relative = path
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        scan_file(&relative, source, &mut findings);
    }
    let mut used = vec![false; EXEMPTIONS.len()];
    let refused = findings
        .into_iter()
        .filter(|f| {
            if let Some(at) = EXEMPTIONS
                .iter()
                .position(|e| e.file == f.file && f.text.contains(e.needle))
            {
                used[at] = true;
                false
            } else {
                true
            }
        })
        .map(|f| format!("{}:{}: {}", f.file, f.line, f.text))
        .collect::<Vec<_>>();
    assert!(
        refused.is_empty(),
        "name project paths through cairn_config::project_source:\n{}",
        refused.join("\n")
    );
    let stale = EXEMPTIONS
        .iter()
        .zip(used)
        .filter(|(_, used)| !used)
        .map(|(e, _)| (e.file, e.needle))
        .collect::<Vec<_>>();
    assert!(stale.is_empty(), "stale exemptions: {stale:?}");
}

#[test]
fn scanner_distinguishes_paths_from_prose_and_test_code() {
    let source = r##"let a = project.join(".cairn");
let b = Path::new(".cairn/config.yaml");
let c = format!(".cairn/{}");
let d = cairn_home().join("x");
let e = "invalid .cairn/config.yaml";
// let ignored = Path::new(".cairn/config.yaml");
#[cfg(test)]
mod tests {
    fn fixture() { project.join(".cairn"); }
}
let f = PathBuf::from(".cairn");
let g = project.join(".cairn/services");
let h = project.join(
    ".cairn"
);
let i = Path::new( ".cairn" );
let j = PathBuf::from(
    ".cairn"
);
/* Path::new(".cairn/config.yaml");
   /* nested ".cairn/config.yaml" */
   ".cairn/config.yaml" */
let k = 0; // ".cairn/config.yaml"
"##;
    let mut findings = Vec::new();
    scan_file("fixture.rs", source, &mut findings);
    assert_eq!(
        findings.iter().map(|f| f.line).collect::<Vec<_>>(),
        vec![1, 2, 3, 11, 12, 14, 16, 18]
    );
}

#[test]
fn scanner_tracks_multiline_literal_boundaries() {
    let source = r###"let raw = r#".cairn/
config.yaml"#;
let normal = ".cairn/
config.yaml";
let newline_raw = r#"
.cairn/config.yaml"#;
let newline_normal = "
.cairn/config.yaml";
let embedded = r##"prose with ".cairn/config.yaml" and /* not a comment */
still prose"##;
let after = ".cairn/config.yaml";
let quote = '"'; let after_quote = ".cairn/config.yaml";
"###;
    let mut findings = Vec::new();
    scan_file("fixture.rs", source, &mut findings);
    assert_eq!(
        findings.iter().map(|f| f.line).collect::<Vec<_>>(),
        vec![1, 3, 11, 12]
    );
}

/// Path spelling alone cannot prove source isolation: a caller can use the
/// canonical helpers while silently manufacturing InTree from a checkout.
fn source_routing_findings(relative: &str, source: &str) -> Vec<String> {
    let lines = production_lines(source);
    let compact: String = lines
        .iter()
        .filter(|line| !line.trim_start().starts_with("//"))
        .flat_map(|line| line.chars().filter(|c| !c.is_whitespace()))
        .collect();
    let mut findings = Vec::new();
    let selection_boundary = matches!(
        relative,
        "os/cairn-config/src/project_source.rs"
            | "os/cairn-core/src/config/project_source_context.rs"
            | "os/cairn-core/src/projects/crud.rs"
    );
    let constructor = compact
        .match_indices("ProjectConfigSource::InTree{checkout:")
        .any(|(start, _)| {
            let after = compact[start..]
                .split_once('}')
                .map(|(_, after)| after)
                .unwrap_or("");
            // Binding a selected variant is not choosing it: allow match arms and
            // destructuring assignments, while still catching value constructors.
            !(after.starts_with("=>") || (after.starts_with('=') && !after.starts_with("==")))
        });
    if !selection_boundary && constructor {
        findings.push(format!(
            "{relative}: constructs InTree instead of receiving the selected source"
        ));
    }
    if compact.contains("LibraryRoots::at(") {
        findings.push(format!(
            "{relative}: path-only library discovery discards project source identity"
        ));
    }
    if relative == "os/cairn-config/src/project_settings.rs" {
        for name in [
            "load_project_settings_strict",
            "load_project_settings_read_only",
            "load_execution_project_policy",
            "load_setup_commands",
            "load_terminal_commands",
            "load_checks",
            "load_checks_contract",
        ] {
            if let Some((_, signature)) = compact.split_once(&format!("pubfn{name}(")) {
                let signature = signature.split(')').next().unwrap_or(signature);
                if signature.contains("&Path") {
                    findings.push(format!(
                        "{relative}: {name} accepts a path instead of an explicit source"
                    ));
                }
            }
        }
    }
    findings
}

#[test]
fn production_callers_preserve_selected_source_identity() {
    let root = src_tauri();
    let mut files = Vec::new();
    rust_files(&root, &root, &mut files);
    let mut findings = Vec::new();
    for file in files {
        let relative = file
            .strip_prefix(&root)
            .unwrap()
            .to_string_lossy()
            .replace('\\', "/");
        let source = std::fs::read_to_string(&file).unwrap();
        findings.extend(source_routing_findings(&relative, &source));
    }
    assert!(
        findings.is_empty(),
        "project source bypasses:\n{}",
        findings.join("\n")
    );
}

#[test]
fn routing_guard_catches_bypasses_without_literal_project_paths() {
    let bypass = "let source = ProjectConfigSource::InTree { checkout: repo };";
    assert_eq!(
        source_routing_findings("os/cairn-core/src/consumer.rs", bypass).len(),
        1
    );
    assert!(
        source_routing_findings("os/cairn-core/src/config/project_source_context.rs", bypass)
            .is_empty()
    );
    assert!(source_routing_findings(
        "os/cairn-config/src/project_settings.rs",
        "let ProjectConfigSource::InTree { checkout: path } = source else { return; };"
    )
    .is_empty());
    assert!(source_routing_findings(
        "os/cairn-config/src/project_settings.rs",
        "match source { ProjectConfigSource::InTree { checkout: path } => use_path(path) }"
    )
    .is_empty());
    assert_eq!(
        source_routing_findings(
            "os/cairn-resources/src/consumer.rs",
            "let roots = LibraryRoots::at(home, Some(repo));"
        )
        .len(),
        1
    );
    assert!(source_routing_findings(
        "os/cairn-core/src/consumer.rs",
        "#[cfg(test)]\nmod tests { let source = ProjectConfigSource::InTree { checkout: repo }; }"
    )
    .is_empty());
}
