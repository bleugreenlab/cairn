use super::*;
use std::collections::BTreeSet;
use std::path::Path;

pub use crate::parse_gate::ParseFailure;
use crate::parse_gate::{is_gated, parse_failure};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ValidationRefusal {
    pub commit: String,
    pub failures: Vec<ParseFailure>,
}

pub fn introduced_parse_failures(
    jj: &JjEnv,
    store: &Path,
    merged: &str,
    sides: &[&str],
    paths: &[String],
) -> Vec<ParseFailure> {
    let mut presence_cache = std::collections::HashMap::new();
    introduced_parse_failures_with(merged, sides, paths, |revision, path| {
        let present = presence_cache
            .entry(revision.to_string())
            .or_insert_with(|| paths_present_at(jj, store, revision, paths));
        match present {
            Ok(present) => file_at_revision(jj, store, revision, path, present),
            Err(error) => Err(error.clone()),
        }
    })
}

pub(super) fn introduced_parse_failures_with(
    merged: &str,
    sides: &[&str],
    paths: &[String],
    mut read: impl FnMut(&str, &str) -> Result<FileContent, String>,
) -> Vec<ParseFailure> {
    let gated: BTreeSet<&String> = paths.iter().filter(|path| is_gated(path)).collect();
    let mut failures = Vec::new();
    for path in gated {
        let text = match read(merged, path) {
            Ok(FileContent::Text(text)) => text,
            Ok(FileContent::Absent | FileContent::Binary) => continue,
            Err(error) => {
                log::warn!("parse gate: could not read `{path}` at `{merged}`: {error}");
                continue;
            }
        };
        let Some(failure) = parse_failure(path, &text) else {
            continue;
        };
        let mut held = false;
        let mut introduced = true;
        for side in sides {
            match read(side, path) {
                Ok(FileContent::Text(text)) => {
                    held = true;
                    if parse_failure(path, &text).is_some() {
                        introduced = false;
                        break;
                    }
                }
                Ok(FileContent::Absent | FileContent::Binary) => {}
                Err(error) => {
                    log::warn!(
                        "parse gate: could not read `{path}` at `{side}`, nothing blamed: {error}"
                    );
                    introduced = false;
                    break;
                }
            }
        }
        if introduced && held {
            failures.push(failure);
        }
    }
    failures
}

pub fn landing_parse_refusal(
    jj: &JjEnv,
    store: &Path,
    target: &str,
    source: &str,
) -> Option<String> {
    let (target_rev, source_rev) = (bookmark_rev(target), bookmark_rev(source));
    let changed = listed_changes(jj, store, &target_rev, &source_rev)?;
    let failures = introduced_parse_failures(jj, store, &source_rev, &[&target_rev], &changed);
    (!failures.is_empty()).then(|| unparseable_landing_refusal(target, source, &failures))
}

pub fn branch_parse_refusal(
    jj: &JjEnv,
    store: &Path,
    target: &str,
    source: &str,
) -> Option<String> {
    let (target_rev, source_rev) = (bookmark_rev(target), bookmark_rev(source));
    let fork = revset_commit(
        jj,
        store,
        &format!("heads(::({target_rev}) & ::({source_rev}))"),
    )?;
    let changed = listed_changes(jj, store, &fork, &source_rev)?;
    let failures =
        introduced_parse_failures(jj, store, &source_rev, &[&fork, &target_rev], &changed);
    (!failures.is_empty()).then(|| unparseable_landing_refusal(target, source, &failures))
}

fn bookmark_rev(name: &str) -> String {
    format!("bookmarks(exact:{name:?})")
}

fn listed_changes(jj: &JjEnv, store: &Path, from: &str, to: &str) -> Option<Vec<String>> {
    changed_paths(jj, store, from, to)
        .map_err(|error| {
            log::warn!("parse gate: could not list `{from}..{to}`, landing unchecked: {error}");
        })
        .ok()
}

pub fn unparseable_landing_refusal(
    target: &str,
    source: &str,
    failures: &[ParseFailure],
) -> String {
    let (subject, verb) = if failures.len() == 1 {
        ("a file", "parses")
    } else {
        ("files", "parse")
    };
    format!(
        "Refusing to merge: `{source}` would land a tree on `{target}` in which {subject} that \
         {verb} on `{target}` no longer {verb}. `{target}` was not advanced.\n{}\nFix the \
         file(s) on `{source}` with ordinary edits (an unparseable file after a base advance is \
         usually a merged list closed twice or an entry outside its brackets), commit, then merge \
         again.",
        render_failures(failures)
    )
}

pub fn render_failures(failures: &[ParseFailure]) -> String {
    failures
        .iter()
        .map(|failure| format!("- {failure}"))
        .collect::<Vec<_>>()
        .join("\n")
}

fn changed_paths(jj: &JjEnv, store: &Path, from: &str, to: &str) -> Result<Vec<String>, String> {
    jj.run(
        store,
        &[
            "diff",
            "--ignore-working-copy",
            "--name-only",
            "--from",
            from,
            "--to",
            to,
        ],
        "jj diff --name-only (parse gate)",
    )
    .map(|listed| {
        listed
            .lines()
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .map(ToOwned::to_owned)
            .collect()
    })
}
