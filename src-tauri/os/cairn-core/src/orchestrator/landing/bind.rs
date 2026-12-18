use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use cairn_common::executor_protocol_ledger as ledger;

use crate::config::project_settings::IdentifierRule;

pub const BIND_SUBJECT: &str = "Bind landing identifiers";

const PROVISIONAL: &str = "NEXT";

const REWRITE_SIZE_LIMIT: usize = 2 * 1024 * 1024;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileEdit {
    Rename { from: String, to: String },
    Rewrite { path: String, content: String },
}

impl FileEdit {
    pub(crate) fn landing_tree_edit(&self) -> cairn_core_base::jj::LandingTreeEdit {
        match self {
            FileEdit::Rename { from, to } => cairn_core_base::jj::LandingTreeEdit::Rename {
                from: from.clone(),
                to: to.clone(),
            },
            FileEdit::Rewrite { path, content } => cairn_core_base::jj::LandingTreeEdit::Rewrite {
                path: path.clone(),
                content: content.clone(),
            },
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Allocation {
    pub kind: String,
    pub value: u64,
    pub name: String,
    pub provisional: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct BindPlan {
    pub edits: Vec<FileEdit>,
    pub allocations: Vec<Allocation>,
    pub notes: Vec<String>,
}

impl BindPlan {
    pub fn summary(&self) -> String {
        self.allocations
            .iter()
            .map(
                |allocation| match allocation.name.strip_prefix("Version ") {
                    Some(version) => format!("{} {version}", allocation.kind),
                    None => format!("{} {}", allocation.kind, allocation.name),
                },
            )
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub(crate) fn commit_message(&self) -> String {
        let mut message = format!("{BIND_SUBJECT}: {}", self.summary());
        if !self.notes.is_empty() {
            message.push_str("\n\n");
            message.push_str(&self.notes.join("\n"));
        }
        message
    }

    fn planned_text(&self, path: &str) -> Option<&str> {
        self.edits.iter().rev().find_map(|edit| match edit {
            FileEdit::Rewrite {
                path: planned,
                content,
            } if planned == path => Some(content.as_str()),
            _ => None,
        })
    }

    fn rewrite(&mut self, path: &str, content: String) {
        self.edits.retain(
            |edit| !matches!(edit, FileEdit::Rewrite { path: planned, .. } if planned == path),
        );
        self.edits.push(FileEdit::Rewrite {
            path: path.to_string(),
            content,
        });
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum Numbered {
    Bound(u64),
    Provisional,
}

fn numbered(name: &str, width: usize) -> Option<(Numbered, &str, &str)> {
    let stem = name.rsplit_once('.').map_or(name, |(stem, _)| stem);
    if let Some(after) = name.strip_prefix(PROVISIONAL) {
        let rest = match after.as_bytes() {
            [b'_', ..] => &after[1..],
            [digit, b'_', ..] if digit.is_ascii_digit() => &after[2..],
            _ => return None,
        };
        return (!rest.is_empty()).then_some((Numbered::Provisional, stem, rest));
    }
    let digits = name.bytes().take_while(u8::is_ascii_digit).count();
    if digits != width || name.as_bytes().get(width) != Some(&b'_') {
        return None;
    }
    let rest = &name[width + 1..];
    if rest.is_empty() {
        return None;
    }
    let value = name[..width].parse().ok()?;
    Some((Numbered::Bound(value), stem, rest))
}

pub(crate) fn replace_tokens(text: &str, substitutions: &BTreeMap<String, String>) -> String {
    let word = |c: Option<char>| c.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
    let mut sites: Vec<(usize, usize, &str)> = Vec::new();
    for (old, new) in substitutions {
        for (at, _) in text.match_indices(old.as_str()) {
            let before = text[..at].chars().next_back();
            let after = text[at + old.len()..].chars().next();
            if !word(before) && !word(after) {
                sites.push((at, at + old.len(), new.as_str()));
            }
        }
    }
    sites.sort_by_key(|(start, _, _)| *start);
    let mut out = String::with_capacity(text.len());
    let mut cursor = 0;
    for (start, end, new) in sites {
        if start < cursor {
            continue;
        }
        out.push_str(&text[cursor..start]);
        out.push_str(new);
        cursor = end;
    }
    out.push_str(&text[cursor..]);
    out
}

pub(crate) fn plan_numbered_file(
    kind: &str,
    directory: &str,
    width: usize,
    tip_names: &BTreeSet<String>,
    target_names: &BTreeSet<String>,
    changed: &[(String, String)],
    plan: &mut BindPlan,
) -> Result<(), String> {
    let taken = target_names
        .iter()
        .filter_map(|name| match numbered(name, width)? {
            (Numbered::Bound(value), _, _) => Some(value),
            (Numbered::Provisional, _, _) => None,
        })
        .max()
        .unwrap_or(0);
    let mut added: Vec<(Numbered, &str, &str, &str)> = tip_names
        .difference(target_names)
        .filter_map(|name| {
            numbered(name, width).map(|(number, stem, rest)| (number, stem, rest, name.as_str()))
        })
        .collect();
    if added.is_empty() {
        return Ok(());
    }
    added.sort_by(|a, b| {
        let key = |(number, stem, _, _): &(Numbered, &str, &str, &str)| match number {
            Numbered::Bound(value) => (0u8, *value, String::new()),
            Numbered::Provisional => (1u8, 0, stem.to_string()),
        };
        key(a).cmp(&key(b))
    });

    let mut substitutions: BTreeMap<String, String> = BTreeMap::new();
    let mut renamed: BTreeMap<String, String> = BTreeMap::new();
    let mut rebound_numbers: Vec<(u64, String)> = Vec::new();
    let mut ambiguous: Vec<String> = Vec::new();
    let mut next = taken;
    for (number, stem, rest, name) in &added {
        next += 1;
        let bound_name = format!("{next:0width$}_{rest}");
        let bound_stem = bound_name
            .rsplit_once('.')
            .map_or(bound_name.as_str(), |(stem, _)| stem)
            .to_string();
        if next.to_string().len() > width {
            return Err(format!(
                "[{kind}] the next number, {next}, does not fit {width} digits in `{directory}`"
            ));
        }
        plan.allocations.push(Allocation {
            kind: kind.to_string(),
            value: next,
            name: bound_stem.clone(),
            provisional: stem.to_string(),
        });
        if *name == bound_name.as_str() {
            continue;
        }
        match number {
            Numbered::Provisional => {
                let sites = quoted_sites(changed, stem);
                if !sites.is_empty() {
                    let name_part = rest.rsplit_once('.').map_or(*rest, |(name, _)| name);
                    ambiguous.push(format!(
                        "`\"{stem}\"` is quoted alone at {}. While the file is provisional that \
                         literal is both its number and its stem, and the landing binds them \
                         apart (`{next:0width$}` and `{bound_stem}`), so it cannot tell which \
                         the code means. Select it by its name, `{name_part}`, which binding \
                         leaves unchanged, or name the file whole (`{name}`)",
                        sites.join(", ")
                    ));
                }
            }
            Numbered::Bound(old) => {
                rebound_numbers.push((*old, bound_stem.clone()));
            }
        }
        plan.notes
            .push(format!("- [{kind}] `{stem}` -> `{bound_stem}`"));
        substitutions.insert(stem.to_string(), bound_stem);
        renamed.insert(
            format!("{directory}/{name}"),
            format!("{directory}/{bound_name}"),
        );
    }
    if !ambiguous.is_empty() {
        return Err(format!("[{kind}] {}", ambiguous.join("; ")));
    }
    for (from, to) in &renamed {
        plan.edits.push(FileEdit::Rename {
            from: from.clone(),
            to: to.clone(),
        });
    }
    if substitutions.is_empty() {
        return Ok(());
    }

    for (path, text) in changed {
        let current = plan.planned_text(path).unwrap_or(text).to_string();
        let rewritten = replace_tokens(&current, &substitutions);
        if rewritten == current {
            continue;
        }
        let landed_path = renamed.get(path).cloned().unwrap_or_else(|| path.clone());
        plan.rewrite(&landed_path, rewritten);
    }

    for (old, bound_stem) in rebound_numbers {
        let digits = format!("{old:0width$}");
        let sites = quoted_sites(changed, &digits);
        if !sites.is_empty() {
            plan.notes.push(format!(
                "  `{digits}` still appears as a bare literal at {}; a number reference does not \
                 follow a binding, so name the migration ({bound_stem}) instead",
                sites.join(", ")
            ));
        }
    }
    Ok(())
}

fn quoted_sites(changed: &[(String, String)], literal: &str) -> Vec<String> {
    let quoted = [format!("\"{literal}\""), format!("'{literal}'")];
    changed
        .iter()
        .filter(|(path, _)| [".rs", ".ts", ".tsx"].iter().any(|ext| path.ends_with(ext)))
        .flat_map(|(path, text)| {
            text.lines()
                .enumerate()
                .filter(|(_, line)| quoted.iter().any(|needle| line.contains(needle.as_str())))
                .map(move |(index, _)| format!("{path}:{}", index + 1))
        })
        .collect()
}

fn landing_refusal(source_branch: &str, target_branch: &str, error: &str) -> String {
    format!(
        "Refusing to merge `{source_branch}` into `{target_branch}`: {error}. \
         `{target_branch}` was not advanced."
    )
}

pub(crate) fn plan_version_heading(
    kind: &str,
    file: &str,
    anchor: &str,
    tip_text: &str,
    target_text: &str,
    plan: &mut BindPlan,
) -> Result<(), String> {
    let tip_text = plan.planned_text(file).unwrap_or(tip_text).to_string();
    let Some(binding) = ledger::plan_binding(&tip_text, target_text, anchor)
        .map_err(|error| format!("[{kind}] {error}"))?
    else {
        return Ok(());
    };
    let authored = match binding.authored {
        ledger::HeadingVersion::Next => ledger::PROVISIONAL.to_string(),
        ledger::HeadingVersion::Bound(value) => value.to_string(),
    };
    plan.allocations.push(Allocation {
        kind: kind.to_string(),
        value: binding.bound,
        name: format!("Version {}", binding.bound),
        provisional: format!("Version {authored}"),
    });
    if !binding.rewrites() {
        return Ok(());
    }
    let content = ledger::apply_binding(&tip_text, &binding, anchor)
        .map_err(|error| format!("[{kind}] {error}"))?;
    plan.notes.push(format!(
        "- [{kind}] `/// Version {authored}` -> `/// Version {}`",
        binding.bound
    ));
    plan.rewrite(file, content);
    Ok(())
}

pub(crate) fn numbered_invariant(
    kind: &str,
    directory: &str,
    width: usize,
    landed_names: &BTreeSet<String>,
    target_names: &BTreeSet<String>,
) -> Result<(), String> {
    let mut numbers: BTreeMap<u64, Vec<&str>> = BTreeMap::new();
    for name in landed_names {
        match numbered(name, width) {
            Some((Numbered::Provisional, _, _)) => {
                return Err(format!(
                    "[{kind}] `{directory}/{name}` would land unbound; only the landing numbers it"
                ))
            }
            Some((Numbered::Bound(value), _, _)) => numbers.entry(value).or_default().push(name),
            None => {}
        }
    }
    if let Some((value, names)) = numbers.iter().find(|(_, names)| names.len() > 1) {
        return Err(format!(
            "[{kind}] {value:0width$} would be taken by {} in `{directory}`",
            names.join(" and ")
        ));
    }
    let taken = target_names
        .iter()
        .filter_map(|name| match numbered(name, width)? {
            (Numbered::Bound(value), _, _) => Some(value),
            _ => None,
        })
        .max()
        .unwrap_or(0);
    let new: Vec<u64> = landed_names
        .difference(target_names)
        .filter_map(|name| match numbered(name, width)? {
            (Numbered::Bound(value), _, _) => Some(value),
            _ => None,
        })
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect();
    let expected: Vec<u64> = (taken + 1..=taken + new.len() as u64).collect();
    if new != expected {
        return Err(format!(
            "[{kind}] the landing adds {new:?} to `{directory}`, which ends at {taken}; a landing \
             adds exactly the next numbers"
        ));
    }
    Ok(())
}

fn names_in(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
    directory: &str,
) -> Result<BTreeSet<String>, String> {
    let prefix = format!("{directory}/");
    Ok(
        cairn_core_base::jj::paths_under_at(jj, store, rev, directory)?
            .into_iter()
            .filter_map(|path| {
                path.strip_prefix(&prefix)
                    .filter(|name| !name.contains('/'))
                    .map(ToOwned::to_owned)
            })
            .collect(),
    )
}

fn changed_paths(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    from: &str,
    to: &str,
) -> Result<Vec<String>, String> {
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
        "jj diff --name-only (landing bind)",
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

pub(crate) fn rules_touched<'a>(
    paths: impl IntoIterator<Item = &'a str>,
    rules: &[(String, IdentifierRule)],
) -> BTreeSet<String> {
    let mut touched = BTreeSet::new();
    for path in paths {
        for (kind, rule) in rules {
            let covers = match rule {
                IdentifierRule::NumberedFile { directory, .. } => path
                    .strip_prefix(directory.as_str())
                    .is_some_and(|rest| rest.starts_with('/')),
                IdentifierRule::VersionHeading { file, .. } => path == file,
            };
            if covers {
                touched.insert(kind.clone());
            }
        }
    }
    touched
}

pub(crate) fn touches_identifiers(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    source: &str,
    target: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<bool, String> {
    if rules.is_empty() {
        return Ok(false);
    }
    let changed = cairn_core_base::jj::logical_changed_files(jj, store, target, source)?;
    Ok(!rules_touched(
        changed.iter().flat_map(|change| {
            std::iter::once(change.path.as_str()).chain(change.previous_path.as_deref())
        }),
        rules,
    )
    .is_empty())
}

pub(crate) trait BindTrees {
    fn names_in(&self, rev: &str, directory: &str) -> Result<BTreeSet<String>, String>;
    fn text_at(&self, rev: &str, path: &str) -> Result<Option<String>, String>;
    fn changed_texts(&self, target: &str, tip: &str) -> Result<PathTexts, String>;
}

pub(crate) struct JjBindTrees<'a> {
    pub jj: &'a cairn_core_base::jj::JjEnv,
    pub store: &'a Path,
}

impl BindTrees for JjBindTrees<'_> {
    fn names_in(&self, rev: &str, directory: &str) -> Result<BTreeSet<String>, String> {
        names_in(self.jj, self.store, rev, directory)
    }

    fn text_at(&self, rev: &str, path: &str) -> Result<Option<String>, String> {
        cairn_core_base::jj::text_at_revision(self.jj, self.store, rev, path)
    }

    fn changed_texts(&self, target: &str, tip: &str) -> Result<PathTexts, String> {
        changed_texts(self.jj, self.store, target, tip)
    }
}

#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct GitBindTrees<'a> {
    pub git_dir: &'a Path,
}

#[cfg_attr(not(test), allow(dead_code))]
const GIT_READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(60);

#[cfg_attr(not(test), allow(dead_code))]
impl GitBindTrees<'_> {
    fn output(&self, args: &[&str], what: &str) -> Result<Vec<u8>, String> {
        let mut command = crate::env::git();
        command.arg("--git-dir").arg(self.git_dir).args(args);
        let output =
            cairn_platform::process::bounded_command_output(&mut command, GIT_READ_TIMEOUT, what)?;
        if !output.status.success() {
            return Err(format!(
                "{what} failed: {}",
                String::from_utf8_lossy(&output.stderr).trim()
            ));
        }
        Ok(output.stdout)
    }

    fn records(bytes: &[u8]) -> impl Iterator<Item = String> + '_ {
        bytes
            .split(|byte| *byte == 0)
            .filter(|record| !record.is_empty())
            .map(|record| String::from_utf8_lossy(record).into_owned())
    }

    fn blob_at(&self, rev: &str, path: &str) -> Result<Option<String>, String> {
        let listed = self.output(&["ls-tree", "-z", rev, "--", path], "git ls-tree (bind)")?;
        let blob = Self::records(&listed).find_map(|record| {
            let (meta, listed_path) = record.split_once('\t')?;
            let mut fields = meta.split(' ');
            let (_mode, kind, oid) = (fields.next()?, fields.next()?, fields.next()?);
            (kind == "blob" && listed_path == path).then(|| oid.to_string())
        });
        Ok(blob)
    }
}

impl BindTrees for GitBindTrees<'_> {
    fn names_in(&self, rev: &str, directory: &str) -> Result<BTreeSet<String>, String> {
        let prefix = format!("{directory}/");
        let listed = self.output(
            &["ls-tree", "-r", "--name-only", "-z", rev, "--", &prefix],
            "git ls-tree (bind names)",
        )?;
        Ok(Self::records(&listed)
            .filter_map(|path| {
                path.strip_prefix(&prefix)
                    .filter(|name| !name.contains('/'))
                    .map(ToOwned::to_owned)
            })
            .collect())
    }

    fn text_at(&self, rev: &str, path: &str) -> Result<Option<String>, String> {
        let Some(blob) = self.blob_at(rev, path)? else {
            return Ok(None);
        };
        let bytes = self.output(&["cat-file", "blob", &blob], "git cat-file (bind)")?;
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| format!("`{path}` is not UTF-8 text at revision `{rev}`"))
    }

    fn changed_texts(&self, target: &str, tip: &str) -> Result<PathTexts, String> {
        let listed = self.output(
            &[
                "diff-tree",
                "-r",
                "--no-renames",
                "--name-only",
                "-z",
                target,
                tip,
            ],
            "git diff-tree (bind)",
        )?;
        let mut texts = Vec::new();
        for path in Self::records(&listed) {
            let Some(blob) = self.blob_at(tip, &path)? else {
                continue;
            };
            let bytes = self.output(&["cat-file", "blob", &blob], "git cat-file (bind)")?;
            if let Ok(text) = String::from_utf8(bytes) {
                if text.len() <= REWRITE_SIZE_LIMIT {
                    texts.push((path, text));
                }
            }
        }
        Ok(texts)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum BindError {
    Read(String),
    Refused(String),
}

pub(crate) fn plan_between(
    trees: &dyn BindTrees,
    target: &str,
    tip: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<BindPlan, BindError> {
    let mut plan = BindPlan::default();
    let mut changed: Option<PathTexts> = None;
    for (kind, rule) in rules {
        match rule {
            IdentifierRule::NumberedFile { directory, width } => {
                let tip_names = trees.names_in(tip, directory).map_err(BindError::Read)?;
                let target_names = trees.names_in(target, directory).map_err(BindError::Read)?;
                if tip_names.difference(&target_names).next().is_none() {
                    continue;
                }
                if changed.is_none() {
                    changed = Some(trees.changed_texts(target, tip).map_err(BindError::Read)?);
                }
                plan_numbered_file(
                    kind,
                    directory,
                    *width,
                    &tip_names,
                    &target_names,
                    changed.as_deref().unwrap_or_default(),
                    &mut plan,
                )
                .map_err(BindError::Refused)?;
            }
            IdentifierRule::VersionHeading { file, anchor } => {
                let (Some(target_text), Some(tip_text)) = (
                    trees.text_at(target, file).map_err(BindError::Read)?,
                    trees.text_at(tip, file).map_err(BindError::Read)?,
                ) else {
                    continue;
                };
                plan_version_heading(kind, file, anchor, &tip_text, &target_text, &mut plan)
                    .map_err(BindError::Refused)?;
            }
        }
    }
    Ok(plan)
}

pub(crate) fn plan_onto(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    branch: &str,
    expected_head: &str,
    target: &str,
    target_branch: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<BindPlan, String> {
    let targets = cairn_vcs::local_bookmark_targets(store, branch)?;
    let [tip] = targets.as_slice() else {
        return Err(format!("bookmark `{branch}` did not resolve to one commit"));
    };
    let refuse = |error: String| landing_refusal(branch, target_branch, &error);
    if tip != expected_head {
        return Err(refuse(format!(
            "the prepared source moved from {expected_head} to {tip}; prepare the landing again"
        )));
    }
    plan_between(&JjBindTrees { jj, store }, target, tip, rules).map_err(|error| match error {
        BindError::Read(error) => error,
        BindError::Refused(error) => refuse(error),
    })
}

fn changed_texts(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    target: &str,
    head: &str,
) -> Result<Vec<(String, String)>, String> {
    let paths = changed_paths(jj, store, target, head)?;
    let present = cairn_core_base::jj::paths_present_at(jj, store, head, &paths)?;
    let mut texts = Vec::new();
    for path in paths {
        if let cairn_core_base::jj::FileContent::Text(text) =
            cairn_core_base::jj::file_at_revision(jj, store, head, &path, &present)?
        {
            if text.len() <= REWRITE_SIZE_LIMIT {
                texts.push((path, text));
            }
        }
    }
    Ok(texts)
}

pub(crate) type PathTexts = Vec<(String, String)>;

pub(crate) struct TipReader<'a> {
    pub names: &'a dyn Fn(&str) -> Result<BTreeSet<String>, String>,
    pub text: &'a dyn Fn(&str) -> Result<Option<String>, String>,
    pub naming: &'a dyn Fn(&[String]) -> Result<PathTexts, String>,
}

fn provisional_names(names: &BTreeSet<String>, width: usize) -> BTreeSet<String> {
    names
        .iter()
        .filter(|name| matches!(numbered(name, width), Some((Numbered::Provisional, _, _))))
        .cloned()
        .collect()
}

fn without_provisional_headings(text: &str, anchor: &str) -> Option<String> {
    let next: BTreeSet<usize> = ledger::block_headings(text, anchor)?
        .into_iter()
        .filter(|heading| heading.version == ledger::HeadingVersion::Next)
        .map(|heading| heading.line_index)
        .collect();
    (!next.is_empty()).then(|| {
        text.split_inclusive('\n')
            .enumerate()
            .filter(|(index, _)| !next.contains(index))
            .map(|(_, line)| line)
            .collect()
    })
}

pub(crate) fn provisional_of(
    rules: &[(String, IdentifierRule)],
    tip: &TipReader<'_>,
) -> Result<Vec<String>, String> {
    let mut found = Vec::new();
    for (_, rule) in rules {
        match rule {
            IdentifierRule::NumberedFile { directory, width } => found.extend(
                provisional_names(&(tip.names)(directory)?, *width)
                    .into_iter()
                    .map(|name| format!("{directory}/{name}")),
            ),
            IdentifierRule::VersionHeading { file, anchor } => {
                if let Some(text) = (tip.text)(file)? {
                    if without_provisional_headings(&text, anchor).is_some() {
                        found.push(format!("{file} (`/// Version NEXT`)"));
                    }
                }
            }
        }
    }
    Ok(found)
}

pub(crate) fn plan_repair_of(
    rules: &[(String, IdentifierRule)],
    tip: &TipReader<'_>,
) -> Result<BindPlan, String> {
    let mut plan = BindPlan::default();
    for (kind, rule) in rules {
        match rule {
            IdentifierRule::NumberedFile { directory, width } => {
                let tip_names = (tip.names)(directory)?;
                let provisional = provisional_names(&tip_names, *width);
                if provisional.is_empty() {
                    continue;
                }
                let settled: BTreeSet<String> =
                    tip_names.difference(&provisional).cloned().collect();
                let stems: Vec<String> = provisional
                    .iter()
                    .filter_map(|name| numbered(name, *width).map(|(_, stem, _)| stem.to_string()))
                    .collect();
                let naming = (tip.naming)(&stems)?;
                plan_numbered_file(
                    kind, directory, *width, &tip_names, &settled, &naming, &mut plan,
                )?;
            }
            IdentifierRule::VersionHeading { file, anchor } => {
                let Some(text) = (tip.text)(file)? else {
                    continue;
                };
                let Some(settled) = without_provisional_headings(&text, anchor) else {
                    continue;
                };
                plan_version_heading(kind, file, anchor, &text, &settled, &mut plan)?;
            }
        }
    }
    Ok(plan)
}

fn texts_naming(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
    tokens: &[String],
) -> Result<Vec<(String, String)>, String> {
    if tokens.is_empty() {
        return Ok(Vec::new());
    }
    let git_dir = cairn_core_base::jj::store_git_dir(store)
        .ok_or_else(|| format!("resolve the backing repository of {}", store.display()))?;
    let mut command = crate::env::git();
    command
        .arg(format!("--git-dir={}", git_dir.display()))
        .args(["grep", "-l", "-I", "-w", "-F"]);
    for token in tokens {
        command.args(["-e", token]);
    }
    let output = command
        .args([rev, "--"])
        .output()
        .map_err(|error| format!("git grep at {rev}: {error}"))?;
    if !output.status.success() && output.status.code() != Some(1) {
        return Err(format!(
            "git grep at {rev}: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    let prefix = format!("{rev}:");
    let mut texts = Vec::new();
    for line in String::from_utf8_lossy(&output.stdout).lines() {
        let path = line.strip_prefix(&prefix).unwrap_or(line);
        if let Some(text) = cairn_core_base::jj::text_at_revision(jj, store, rev, path)? {
            if text.len() <= REWRITE_SIZE_LIMIT {
                texts.push((path.to_string(), text));
            }
        }
    }
    Ok(texts)
}

pub(crate) fn with_tip_reader<T>(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
    read: impl FnOnce(&TipReader<'_>) -> Result<T, String>,
) -> Result<T, String> {
    read(&TipReader {
        names: &|directory| names_in(jj, store, rev, directory),
        text: &|path| cairn_core_base::jj::text_at_revision(jj, store, rev, path),
        naming: &|tokens| texts_naming(jj, store, rev, tokens),
    })
}

pub(crate) fn plan_repair(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    tip: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<BindPlan, String> {
    with_tip_reader(jj, store, tip, |reader| plan_repair_of(rules, reader))
}

pub fn validate_landing(
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    head: &str,
    target: &str,
    target_branch: &str,
    source_branch: &str,
    rules: &[(String, IdentifierRule)],
) -> Result<(), String> {
    let changed = changed_paths(jj, store, target, head)?;
    let failures =
        cairn_core_base::jj::introduced_parse_failures(jj, store, head, &[target], &changed);
    if !failures.is_empty() {
        return Err(cairn_core_base::jj::unparseable_landing_refusal(
            target_branch,
            source_branch,
            &failures,
        ));
    }
    for (kind, rule) in rules {
        let violation = match rule {
            IdentifierRule::NumberedFile { directory, width } => numbered_invariant(
                kind,
                directory,
                *width,
                &names_in(jj, store, head, directory)?,
                &names_in(jj, store, target, directory)?,
            ),
            IdentifierRule::VersionHeading { file, anchor } => match (
                cairn_core_base::jj::text_at_revision(jj, store, head, file)?,
                cairn_core_base::jj::text_at_revision(jj, store, target, file)?,
            ) {
                (Some(landed), Some(destination)) => {
                    ledger::landed_invariant(&landed, &destination, anchor)
                        .map_err(|error| format!("[{kind}] {error}"))
                }
                _ => Ok(()),
            },
        };
        violation.map_err(|error| landing_refusal(source_branch, target_branch, &error))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn names(list: &[&str]) -> BTreeSet<String> {
        list.iter().map(|name| (*name).to_string()).collect()
    }

    const DIR: &str = "src-tauri/turso_migrations";

    fn bind(tip: &[&str], target: &[&str], changed: &[(&str, &str)]) -> Result<BindPlan, String> {
        let mut plan = BindPlan::default();
        let changed: Vec<(String, String)> = changed
            .iter()
            .map(|(path, text)| ((*path).to_string(), (*text).to_string()))
            .collect();
        plan_numbered_file(
            "migration",
            DIR,
            4,
            &names(tip),
            &names(target),
            &changed,
            &mut plan,
        )?;
        Ok(plan)
    }

    #[test]
    fn two_next_files_against_one_tip_bind_consecutively_in_lexical_order() {
        let plan = bind(
            &["0283_old.sql", "NEXT_b.sql", "NEXT1_a.sql"],
            &["0283_old.sql"],
            &[],
        )
        .unwrap();
        assert_eq!(
            plan.edits,
            vec![
                FileEdit::Rename {
                    from: format!("{DIR}/NEXT1_a.sql"),
                    to: format!("{DIR}/0284_a.sql"),
                },
                FileEdit::Rename {
                    from: format!("{DIR}/NEXT_b.sql"),
                    to: format!("{DIR}/0285_b.sql"),
                },
            ]
        );
    }

    #[test]
    fn back_to_back_landings_take_n_plus_one_then_n_plus_two() {
        let first = bind(&["0283_old.sql", "NEXT_a.sql"], &["0283_old.sql"], &[]).unwrap();
        assert_eq!(first.allocations[0].value, 284);
        let second = bind(
            &["0283_old.sql", "0284_a.sql", "NEXT_b.sql"],
            &["0283_old.sql", "0284_a.sql"],
            &[],
        )
        .unwrap();
        assert_eq!(second.allocations[0].value, 285);
        assert_eq!(second.allocations[0].name, "0285_b");
        assert_eq!(second.allocations[0].provisional, "NEXT_b");
    }

    #[test]
    fn a_hand_numbered_collision_is_rebound_and_its_literals_reported() {
        let plan = bind(
            &["0283_old.sql", "0284_theirs.sql", "0284_mine.sql"],
            &["0283_old.sql", "0284_theirs.sql"],
            &[(
                "src-tauri/os/cairn-db/src/x.rs",
                "let m = \"0284\"; // the version\n",
            )],
        )
        .unwrap();
        assert_eq!(
            plan.edits[0],
            FileEdit::Rename {
                from: format!("{DIR}/0284_mine.sql"),
                to: format!("{DIR}/0285_mine.sql"),
            }
        );
        assert!(
            plan.notes
                .iter()
                .any(|note| note.contains("src-tauri/os/cairn-db/src/x.rs:1")),
            "{:?}",
            plan.notes
        );
    }

    #[test]
    fn a_hand_number_that_is_already_next_is_kept_and_still_recorded() {
        let plan = bind(&["0283_old.sql", "0284_mine.sql"], &["0283_old.sql"], &[]).unwrap();
        assert!(plan.edits.is_empty());
        assert_eq!(plan.allocations.len(), 1);
        assert_eq!(plan.allocations[0].name, "0284_mine");
    }

    #[test]
    fn the_stem_token_is_rewritten_in_every_branch_changed_file() {
        let plan = bind(
            &["0283_old.sql", "NEXT_mine.sql"],
            &["0283_old.sql"],
            &[
                ("docs/notes.md", "see NEXT_mine.sql, not NEXT_mine_two\n"),
                (
                    "src-tauri/turso_migrations/NEXT_mine.sql",
                    "-- lineage: shared\n-- follows NEXT_mine\nSELECT 1;\n",
                ),
                ("src/untouched.rs", "fn nothing() {}\n"),
            ],
        )
        .unwrap();
        assert_eq!(
            plan.edits,
            vec![
                FileEdit::Rename {
                    from: format!("{DIR}/NEXT_mine.sql"),
                    to: format!("{DIR}/0284_mine.sql"),
                },
                FileEdit::Rewrite {
                    path: "docs/notes.md".into(),
                    content: "see 0284_mine.sql, not NEXT_mine_two\n".into(),
                },
                FileEdit::Rewrite {
                    path: format!("{DIR}/0284_mine.sql"),
                    content: "-- lineage: shared\n-- follows 0284_mine\nSELECT 1;\n".into(),
                },
            ]
        );
    }

    #[test]
    fn a_rust_reference_to_the_stem_is_rewritten_and_not_called_equivalent() {
        let plan = bind(
            &["0283_old.sql", "NEXT_mine.sql"],
            &["0283_old.sql"],
            &[("src/lib.rs", "include_str!(\"../NEXT_mine.sql\");\n")],
        )
        .unwrap();
        assert!(plan.edits.contains(&FileEdit::Rewrite {
            path: "src/lib.rs".into(),
            content: "include_str!(\"../0284_mine.sql\");\n".into(),
        }));
    }

    #[test]
    fn a_provisional_stem_quoted_alone_is_refused_with_every_site() {
        let error = bind(
            &["0327_prev.sql", "NEXT_channel_ambient.sql"],
            &["0327_prev.sql"],
            &[
                (
                    "src-tauri/os/cairn-db/src/storage/migrations.rs",
                    "let head = TURSO_MIGRATIONS\n    .iter()\n    .take_while(|migration| migration.version != \"NEXT_channel_ambient\")\n",
                ),
                (
                    "scripts/lib/migration-check.test.ts",
                    "expect(version).toBe('NEXT_channel_ambient');\n",
                ),
                ("docs/notes.md", "\"NEXT_channel_ambient\" in prose is a reference\n"),
            ],
        )
        .unwrap_err();
        assert!(
            error.contains("src-tauri/os/cairn-db/src/storage/migrations.rs:3"),
            "{error}"
        );
        assert!(
            error.contains("scripts/lib/migration-check.test.ts:1"),
            "{error}"
        );
        assert!(!error.contains("docs/notes.md"), "{error}");
    }

    #[test]
    fn file_references_and_names_still_bind_beside_number_literals() {
        let migrations = "// NEXT_channel_ambient rebuilds two tables\n\
                          include_str!(\"../turso_migrations/NEXT_channel_ambient.sql\");\n\
                          .take_while(|m| m.version != \"0130\")\n\
                          .take_while(|m| m.name != \"channel_ambient\")\n";
        let plan = bind(
            &["0327_prev.sql", "NEXT_channel_ambient.sql"],
            &["0327_prev.sql"],
            &[(
                "src-tauri/os/cairn-db/src/storage/migrations.rs",
                migrations,
            )],
        )
        .unwrap();
        assert!(plan.edits.contains(&FileEdit::Rewrite {
            path: "src-tauri/os/cairn-db/src/storage/migrations.rs".into(),
            content: migrations.replace("NEXT_channel_ambient", "0328_channel_ambient"),
        }));
    }

    #[test]
    fn a_hand_numbered_stem_quoted_alone_is_rewritten() {
        let plan = bind(
            &["0283_old.sql", "0284_theirs.sql", "0284_mine.sql"],
            &["0283_old.sql", "0284_theirs.sql"],
            &[("src/x.rs", "let stem = \"0284_mine\";\n")],
        )
        .unwrap();
        assert!(plan.edits.contains(&FileEdit::Rewrite {
            path: "src/x.rs".into(),
            content: "let stem = \"0285_mine\";\n".into(),
        }));
    }

    #[test]
    fn the_numbered_invariant_refuses_next_a_duplicate_and_a_gap() {
        let target = names(&["0283_old.sql"]);
        assert!(numbered_invariant(
            "m",
            DIR,
            4,
            &names(&["0283_old.sql", "0284_a.sql"]),
            &target
        )
        .is_ok());
        assert!(numbered_invariant(
            "m",
            DIR,
            4,
            &names(&["0283_old.sql", "NEXT_a.sql"]),
            &target
        )
        .unwrap_err()
        .contains("unbound"));
        assert!(numbered_invariant(
            "m",
            DIR,
            4,
            &names(&["0283_old.sql", "0283_a.sql"]),
            &target
        )
        .unwrap_err()
        .contains("would be taken by"));
        assert!(numbered_invariant(
            "m",
            DIR,
            4,
            &names(&["0283_old.sql", "0285_a.sql"]),
            &target
        )
        .unwrap_err()
        .contains("exactly the next numbers"));
    }

    const PROTOCOL: &str = "src-tauri/os/cairn-common/src/executor_protocol.rs";
    const ANCHOR: &str = "EXECUTOR_PROTOCOL_VERSION";
    const CONSTANT: &str =
        "pub const EXECUTOR_PROTOCOL_VERSION: u32 = derived::EXECUTOR_PROTOCOL_VERSION;\n";

    #[test]
    fn a_next_heading_binds_one_above_the_tip() {
        let target = format!("/// Version 157 adds main's.\n{CONSTANT}");
        let tip = format!(
            "/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/5222) adds x.\n{CONSTANT}"
        );
        let mut plan = BindPlan::default();
        plan_version_heading(
            "executor-protocol",
            PROTOCOL,
            ANCHOR,
            &tip,
            &target,
            &mut plan,
        )
        .unwrap();
        let FileEdit::Rewrite { content, .. } = &plan.edits[0] else {
            panic!("a rewrite");
        };
        assert!(content.contains("/// Version 158 (cairn/5222) adds x.\n"));
        assert_eq!(ledger::landed_invariant(content, &target, ANCHOR), Ok(()));
    }

    #[test]
    fn two_next_headings_landing_back_to_back_take_consecutive_versions() {
        let main = format!("/// Version 157 adds main's.\n{CONSTANT}");
        let first =
            format!("/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/1) a.\n{CONSTANT}");
        let mut plan = BindPlan::default();
        plan_version_heading("p", PROTOCOL, ANCHOR, &first, &main, &mut plan).unwrap();
        let FileEdit::Rewrite {
            content: landed, ..
        } = plan.edits[0].clone()
        else {
            panic!("a rewrite");
        };
        let second = landed.replace(
            CONSTANT,
            &format!("///\n/// Version NEXT (cairn/2) b.\n{CONSTANT}"),
        );
        let mut plan = BindPlan::default();
        plan_version_heading("p", PROTOCOL, ANCHOR, &second, &landed, &mut plan).unwrap();
        assert_eq!(plan.allocations[0].value, 159);
    }

    #[test]
    fn a_collided_hand_heading_is_rebound_and_moves_what_the_code_sees() {
        let target = format!("/// Version 157 adds main's.\n{CONSTANT}");
        let tip =
            format!("/// Version 157 adds main's.\n///\n/// Version 157 adds mine.\n{CONSTANT}");
        let mut plan = BindPlan::default();
        plan_version_heading("p", PROTOCOL, ANCHOR, &tip, &target, &mut plan).unwrap();
        assert_eq!(plan.allocations[0].value, 158);
        assert_eq!(plan.allocations[0].provisional, "Version 157");
    }

    fn repair(files: &[(&str, &str)]) -> Result<BindPlan, String> {
        let files: BTreeMap<String, String> = files
            .iter()
            .map(|(path, text)| ((*path).to_string(), (*text).to_string()))
            .collect();
        let names = |directory: &str| {
            let prefix = format!("{directory}/");
            Ok(files
                .keys()
                .filter_map(|path| path.strip_prefix(&prefix))
                .filter(|name| !name.contains('/'))
                .map(ToOwned::to_owned)
                .collect())
        };
        let text = |path: &str| Ok(files.get(path).cloned());
        let naming = |tokens: &[String]| {
            let erase: BTreeMap<String, String> = tokens
                .iter()
                .map(|token| (token.clone(), String::new()))
                .collect();
            Ok(files
                .iter()
                .filter(|(_, text)| replace_tokens(text, &erase) != **text)
                .map(|(path, text)| (path.clone(), text.clone()))
                .collect())
        };
        let rules = [
            (
                "migration".to_string(),
                IdentifierRule::NumberedFile {
                    directory: DIR.into(),
                    width: 4,
                },
            ),
            (
                "executor-protocol".to_string(),
                IdentifierRule::VersionHeading {
                    file: PROTOCOL.into(),
                    anchor: ANCHOR.into(),
                },
            ),
        ];
        plan_repair_of(
            &rules,
            &TipReader {
                names: &names,
                text: &text,
                naming: &naming,
            },
        )
    }

    const ROWID_SQL: &str = "CREATE TABLE placements (id INTEGER PRIMARY KEY);\n";

    fn protocol(headings: &[&str]) -> String {
        let block = headings
            .iter()
            .map(|heading| format!("/// Version {heading}.\n"))
            .collect::<Vec<_>>()
            .join("///\n");
        format!("{block}{CONSTANT}")
    }

    #[test]
    fn a_tip_carrying_a_next_migration_and_heading_binds_both_in_one_plan() {
        let tip_protocol = protocol(&["157 (cairn/1) a", "NEXT (cairn/8783) b"]);
        let notes = "see NEXT_rowid.sql\n";
        let plan = repair(&[
            (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
            (&format!("{DIR}/NEXT_rowid.sql"), ROWID_SQL),
            ("docs/notes.md", notes),
            (PROTOCOL, &tip_protocol),
        ])
        .unwrap();
        let bound_protocol = tip_protocol.replace("Version NEXT", "Version 158");
        assert_eq!(
            plan.edits,
            vec![
                FileEdit::Rename {
                    from: format!("{DIR}/NEXT_rowid.sql"),
                    to: format!("{DIR}/0284_rowid.sql"),
                },
                FileEdit::Rewrite {
                    path: "docs/notes.md".into(),
                    content: "see 0284_rowid.sql\n".into(),
                },
                FileEdit::Rewrite {
                    path: PROTOCOL.into(),
                    content: bound_protocol.clone(),
                },
            ],
            "the migration is renamed, never rewritten"
        );
        assert_eq!(
            plan.summary(),
            "migration 0284_rowid, executor-protocol 158"
        );
        assert!(plan.commit_message().starts_with(BIND_SUBJECT));

        let repaired = repair(&[
            (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
            (&format!("{DIR}/0284_rowid.sql"), ROWID_SQL),
            ("docs/notes.md", "see 0284_rowid.sql\n"),
            (PROTOCOL, &bound_protocol),
        ])
        .unwrap();
        assert_eq!(
            repaired,
            BindPlan::default(),
            "a repaired tip needs nothing"
        );
    }

    #[test]
    fn a_repair_after_an_in_flight_landing_binds_past_its_numbers() {
        let plan = repair(&[
            (&format!("{DIR}/0283_old.sql"), "SELECT 1;\n"),
            (&format!("{DIR}/0284_landed.sql"), "SELECT 2;\n"),
            (&format!("{DIR}/NEXT_rowid.sql"), ROWID_SQL),
            (
                PROTOCOL,
                &protocol(&["157 a", "158 (cairn/2) landed", "NEXT (cairn/8783) b"]),
            ),
        ])
        .unwrap();
        let values: Vec<(&str, u64)> = plan
            .allocations
            .iter()
            .map(|allocation| (allocation.kind.as_str(), allocation.value))
            .collect();
        assert_eq!(values, [("migration", 285), ("executor-protocol", 159)]);
        assert_eq!(plan.allocations[0].provisional, "NEXT_rowid");
    }

    #[test]
    fn the_git_reader_plans_what_the_jj_reader_plans() {
        use cairn_core_base::jj::testing::{git, git_stdout, init_project};
        let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
            return;
        };
        let root = tempfile::tempdir().unwrap();
        let repo = root.path().join("repo");
        std::fs::create_dir_all(repo.join(DIR)).unwrap();
        std::fs::create_dir_all(repo.join("src-tauri/os/cairn-common/src")).unwrap();
        std::fs::create_dir_all(repo.join("docs")).unwrap();
        init_project(&repo);
        std::fs::write(repo.join(DIR).join("0283_old.sql"), "SELECT 1;\n").unwrap();
        std::fs::write(
            repo.join(PROTOCOL),
            format!("/// Version 157 adds main's.\n{CONSTANT}"),
        )
        .unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "target"]);
        let target = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-q", "-b", "agent"]);
        std::fs::write(repo.join(DIR).join("NEXT_b.sql"), "SELECT 2;\n").unwrap();
        std::fs::write(repo.join(DIR).join("NEXT_a.sql"), "-- before NEXT_b\n").unwrap();
        std::fs::write(repo.join("docs/notes.md"), "see NEXT_a.sql\n").unwrap();
        std::fs::write(
            repo.join(PROTOCOL),
            format!("/// Version 157 adds main's.\n///\n/// Version NEXT (cairn/1) x.\n{CONSTANT}"),
        )
        .unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-q", "-m", "agent"]);
        let tip = git_stdout(&repo, &["rev-parse", "HEAD"]);
        git(&repo, &["checkout", "-q", "main"]);

        let config_dir = root.path().join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let jj = cairn_core_base::jj::environment(&bin, &config_dir);
        let store = cairn_core_base::jj::project_store_dir(&config_dir, &repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();

        let rules = vec![
            (
                "migration".to_string(),
                IdentifierRule::NumberedFile {
                    directory: DIR.into(),
                    width: 4,
                },
            ),
            (
                "executor-protocol".to_string(),
                IdentifierRule::VersionHeading {
                    file: PROTOCOL.into(),
                    anchor: ANCHOR.into(),
                },
            ),
        ];
        let through_jj = plan_between(
            &JjBindTrees {
                jj: &jj,
                store: &store,
            },
            &target,
            &tip,
            &rules,
        )
        .unwrap();
        let git_dir = repo.join(".git");
        let through_git =
            plan_between(&GitBindTrees { git_dir: &git_dir }, &target, &tip, &rules).unwrap();
        assert_eq!(through_git, through_jj);
        let values: Vec<(&str, u64)> = through_git
            .allocations
            .iter()
            .map(|allocation| (allocation.name.as_str(), allocation.value))
            .collect();
        assert_eq!(
            values,
            [("0284_a", 284), ("0285_b", 285), ("Version 158", 158)]
        );
        assert!(through_git.edits.contains(&FileEdit::Rewrite {
            path: "docs/notes.md".into(),
            content: "see 0284_a.sql\n".into(),
        }));
    }

    #[test]
    fn whole_tokens_only() {
        let substitutions = BTreeMap::from([("NEXT_a".to_string(), "0284_a".to_string())]);
        assert_eq!(
            replace_tokens("NEXT_a NEXT_a_b xNEXT_a \"NEXT_a.sql\"", &substitutions),
            "0284_a NEXT_a_b xNEXT_a \"0284_a.sql\""
        );
    }
}
