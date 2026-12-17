use std::fs;
use std::path::{Path, PathBuf};

use cairn_uri::parse_uri;

const PLACEHOLDER_SEGMENTS: &[&str] = &[
    "P",
    "N",
    "PROJ",
    "PROJECT",
    "NUMBER",
    "ISSUE",
    "EXEC",
    "NODE",
    "TASK",
    "THREAD",
    "NAME",
    "ID",
    "SEQ",
    "PROVIDER",
    "CONVERSATION",
];

const APP_LINK_HOSTS: &[&str] = &["auth-callback"];

fn continues_uri(c: char) -> bool {
    !c.is_whitespace()
        && !matches!(
            c,
            ')' | ']' | '}' | '>' | '"' | '\'' | '`' | '<' | '(' | '|' | '\\'
        )
}

const TRAILING_PUNCTUATION: &[char] = &['.', ',', ';', ':', '!', '?', '*'];

fn is_template(candidate: &str, next: Option<char>) -> bool {
    if matches!(next, Some('<' | '{'))
        || candidate.contains('{')
        || candidate.contains("...")
        || candidate.contains('…')
    {
        return true;
    }
    if candidate.ends_with('/') {
        return true;
    }
    let path = candidate["cairn://".len()..]
        .split(['?', '#'])
        .next()
        .unwrap_or_default();
    path.split('/')
        .any(|segment| PLACEHOLDER_SEGMENTS.contains(&segment))
}

fn unparseable(text: &str) -> Vec<(usize, String)> {
    let mut found = Vec::new();
    for (index, line) in text.lines().enumerate() {
        if line.to_ascii_lowercase().contains("invalid") {
            continue;
        }
        let mut rest = line;
        while let Some(start) = rest.find("cairn://") {
            let tail = &rest[start..];
            let end = tail
                .char_indices()
                .find(|(_, c)| !continues_uri(*c))
                .map(|(at, _)| at)
                .unwrap_or(tail.len());
            let candidate = tail[..end].trim_end_matches(TRAILING_PUNCTUATION);
            let next = tail[end..].chars().next();
            let host = candidate["cairn://".len()..].split(['/', '?']).next();
            let app_link = host.is_some_and(|host| APP_LINK_HOSTS.contains(&host));
            if !app_link && !is_template(candidate, next) && parse_uri(candidate).is_none() {
                found.push((index + 1, candidate.to_string()));
            }
            rest = &tail[end.max(1)..];
        }
    }
    found
}

fn files_under(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = fs::read_dir(dir) else {
        return;
    };
    for entry in entries.flatten() {
        let path = entry.path();
        if path.is_dir() {
            files_under(&path, out);
        } else {
            out.push(path);
        }
    }
}

#[test]
fn every_taught_cairn_address_parses() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../..");
    let docs = root.join("docs");
    let plans = docs.join("plans");
    let skills = root.join(".cairn/skills");
    let mcp_server = root.join("src-tauri/os/cairn-mcp-server/src");

    let mut files = Vec::new();
    let mut doc_files = Vec::new();
    files_under(&docs, &mut doc_files);
    files.extend(
        doc_files
            .into_iter()
            .filter(|path| !path.starts_with(&plans))
            .filter(|path| path.extension().is_some_and(|ext| ext == "md")),
    );
    files_under(&skills, &mut files);
    files.push(mcp_server.join("server.rs"));
    files.push(mcp_server.join("schemas.rs"));
    files.sort();
    assert!(
        files.len() > 100,
        "scanned only {} files; is the repository root {}?",
        files.len(),
        root.display()
    );

    let mut failures = Vec::new();
    for file in &files {
        let Ok(text) = fs::read_to_string(file) else {
            continue;
        };
        let shown = file
            .strip_prefix(&root)
            .unwrap_or(file)
            .display()
            .to_string();
        for (line, address) in unparseable(&text) {
            failures.push(format!("  {shown}:{line}: {address}"));
        }
    }
    assert!(
        failures.is_empty(),
        "{} cairn:// address(es) in docs, skills or tool descriptions do not parse. \
         Fix each address, or add the kind through cairn-uri (src-tauri/os/cairn-uri) \
         if the resource is real:\n{}",
        failures.len(),
        failures.join("\n")
    );
}
