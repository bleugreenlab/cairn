use super::*;
use futures::AsyncReadExt as _;
use jj_lib::backend::{CommitId, FileId, TreeValue};
use jj_lib::commit::Commit;
use jj_lib::repo_path::{RepoPath, RepoPathBuf};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Instant;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct MergeDeadline(Option<Instant>);

impl MergeDeadline {
    pub const NONE: Self = Self(None);

    pub fn at(deadline: Instant) -> Self {
        Self(Some(deadline))
    }

    pub fn expired(&self) -> bool {
        self.0.is_some_and(|deadline| Instant::now() >= deadline)
    }

    pub fn check(&self, ctx: &str) -> Result<(), String> {
        if self.expired() {
            // WHY: is_jj_timeout_error and the reconcile failure classifier match the phrase an
            // exhausted subprocess budget uses, so both expiries classify as timeouts.
            return Err(format!("{ctx} timed out: operation budget exhausted"));
        }
        Ok(())
    }
}

const MARKER_LEN: usize = 7;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FileContent {
    Text(String),
    Absent,
    Binary,
}

pub fn paths_under_at(
    jj: &JjEnv,
    store: &Path,
    rev: &str,
    directory: &str,
) -> Result<BTreeSet<String>, String> {
    let listed = jj.run(
        store,
        &[
            "file",
            "list",
            "--ignore-working-copy",
            "-r",
            rev,
            "--",
            directory,
        ],
        "jj file list (directory at revision)",
    )?;
    Ok(listed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

impl FileContent {
    pub fn mergeable(&self) -> Option<&str> {
        match self {
            Self::Text(text) => Some(text),
            Self::Absent => Some(""),
            Self::Binary => None,
        }
    }
}

pub fn paths_present_at(
    jj: &JjEnv,
    store: &Path,
    rev: &str,
    paths: &[String],
) -> Result<BTreeSet<String>, String> {
    if paths.is_empty() {
        return Ok(BTreeSet::new());
    }
    let mut args = vec!["file", "list", "--ignore-working-copy", "-r", rev, "--"];
    args.extend(paths.iter().map(String::as_str));
    let listed = jj.run(store, &args, "jj file list (merge preview presence)")?;
    Ok(listed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(ToOwned::to_owned)
        .collect())
}

pub fn file_at_revision(
    jj: &JjEnv,
    store: &Path,
    rev: &str,
    path: &str,
    present: &BTreeSet<String>,
) -> Result<FileContent, String> {
    if !present.contains(path) {
        return Ok(FileContent::Absent);
    }
    // WHY: `run` trims its output, which would rewrite the file's leading and trailing bytes.
    let bytes = jj.run_bytes(
        store,
        &[
            "file",
            "show",
            "--ignore-working-copy",
            "-r",
            rev,
            "--",
            path,
        ],
        "jj file show (merge preview)",
    )?;
    Ok(FileContent::from_bytes(bytes))
}

impl FileContent {
    fn from_bytes(bytes: Vec<u8>) -> Self {
        match String::from_utf8(bytes) {
            Ok(text) => Self::Text(text),
            Err(_) => Self::Binary,
        }
    }
}

pub fn text_at_revision(
    jj: &JjEnv,
    store: &Path,
    rev: &str,
    path: &str,
) -> Result<Option<String>, String> {
    let present = paths_present_at(jj, store, rev, &[path.to_string()])?;
    match file_at_revision(jj, store, rev, path, &present)? {
        FileContent::Text(text) => Ok(Some(text)),
        FileContent::Absent => Ok(None),
        FileContent::Binary => Err(format!("`{path}` is not UTF-8 text at revision `{rev}`")),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MergeSides {
    pub base: FileContent,
    pub ours: FileContent,
    pub theirs: FileContent,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MergePreview {
    Clean(String),
    Conflicted { text: String, regions: usize },
}

impl MergePreview {
    pub fn text(&self) -> &str {
        match self {
            Self::Clean(text) => text,
            Self::Conflicted { text, .. } => text,
        }
    }

    pub fn regions(&self) -> usize {
        match self {
            Self::Clean(_) => 0,
            Self::Conflicted { regions, .. } => *regions,
        }
    }
}

pub fn merge_preview(base: &str, ours: &str, theirs: &str) -> MergePreview {
    match diffy::merge(base, ours, theirs) {
        Ok(text) => MergePreview::Clean(text),
        Err(text) => {
            let regions = count_conflict_regions(&text);
            MergePreview::Conflicted { text, regions }
        }
    }
}

pub fn completion_candidate(base: &str, ours: &str, theirs: &str) -> String {
    completion_candidate_within(base, ours, theirs, MergeDeadline::NONE)
        .expect("a merge without a deadline cannot expire")
}

fn completion_candidate_within(
    base: &str,
    ours: &str,
    theirs: &str,
    deadline: MergeDeadline,
) -> Result<String, String> {
    let merged = match merge_preview(base, ours, theirs) {
        MergePreview::Clean(text) => text,
        MergePreview::Conflicted { text, .. } => resolve_conflict_regions(&text),
    };
    deadline.check("three-way merge")?;
    without_reinsertions(base, ours, theirs, merged, deadline)
}

fn without_reinsertions(
    base: &str,
    ours: &str,
    theirs: &str,
    candidate: String,
    deadline: MergeDeadline,
) -> Result<String, String> {
    if candidate == ours {
        return Ok(candidate);
    }
    // WHY: a context longer than both inputs makes diffy emit one hunk spanning every line.
    let patch = diffy::DiffOptions::new()
        .set_context_len(ours.len() + candidate.len())
        .create_patch(ours, &candidate);
    let base_lines: BTreeSet<&str> = base.split_inclusive('\n').map(bare_line).collect();
    let ours_lines: Vec<&str> = ours.split_inclusive('\n').map(bare_line).collect();
    let theirs_lines: Vec<&str> = theirs.split_inclusive('\n').map(bare_line).collect();
    let already_held = |block: &[&str]| {
        let blank = |line: &&str| line.trim().is_empty();
        let start = block.iter().position(|line| !blank(line));
        let end = block.iter().rposition(|line| !blank(line));
        let (Some(start), Some(end)) = (start, end) else {
            return false;
        };
        let block = &block[start..=end];
        block.iter().any(|line| !base_lines.contains(line))
            && count_block(&ours_lines, block) >= count_block(&theirs_lines, block)
    };

    let mut out = String::with_capacity(candidate.len());
    let mut dropped_any = false;
    for hunk in patch.hunks() {
        let lines = hunk.lines();
        let mut index = 0;
        while index < lines.len() {
            if let diffy::Line::Context(text) = lines[index] {
                out.push_str(text);
                index += 1;
                continue;
            }
            deadline.check("three-way merge (reinsertion check)")?;
            let start = index;
            while index < lines.len() && !matches!(lines[index], diffy::Line::Context(_)) {
                index += 1;
            }
            let group = &lines[start..index];
            let inserted: Vec<&str> = group
                .iter()
                .filter_map(|line| match line {
                    diffy::Line::Insert(text) => Some(*text),
                    _ => None,
                })
                .collect();
            let pure_insertion = inserted.len() == group.len();
            let block: Vec<&str> = inserted.iter().copied().map(bare_line).collect();
            if pure_insertion && already_held(&block) {
                dropped_any = true;
                continue;
            }
            for text in inserted {
                out.push_str(text);
            }
        }
    }
    Ok(if dropped_any { out } else { candidate })
}

fn count_block(lines: &[&str], block: &[&str]) -> usize {
    if block.is_empty() || block.len() > lines.len() {
        return 0;
    }
    lines
        .windows(block.len())
        .filter(|window| *window == block)
        .count()
}

const DUPLICATION_WINDOW: usize = 4;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DuplicatedBlock {
    pub line: usize,
    pub excerpt: String,
    pub merged: usize,
    pub ours: usize,
    pub theirs: usize,
}

impl DuplicatedBlock {
    pub fn describe(&self) -> String {
        format!(
            "the merge holds the block starting `{}` {} times, where the branch holds it {} and \
             the incoming side {}: content the incoming side added that the branch already \
             carries was inserted again",
            self.excerpt, self.merged, self.ours, self.theirs
        )
    }
}

pub fn duplicated_incoming_block(
    fork: &str,
    ours: &str,
    theirs: &str,
    merged: &str,
) -> Option<DuplicatedBlock> {
    let numbered = significant_lines(merged);
    let merged_lines: Vec<&str> = numbered.iter().map(|(_, line)| *line).collect();
    let sides = [fork, ours, theirs].map(|text| {
        significant_lines(text)
            .into_iter()
            .map(|(_, line)| line)
            .collect::<Vec<_>>()
    });
    let [fork_counts, ours_counts, theirs_counts] =
        [&sides[0], &sides[1], &sides[2]].map(|lines| window_counts(lines));
    let merged_counts = window_counts(&merged_lines);
    merged_lines
        .windows(DUPLICATION_WINDOW)
        .enumerate()
        .find_map(|(index, window)| {
            let count = |counts: &std::collections::HashMap<&[&str], usize>| {
                counts.get(window).copied().unwrap_or(0)
            };
            let (merged, ours, theirs) = (
                count(&merged_counts),
                count(&ours_counts),
                count(&theirs_counts),
            );
            (theirs > count(&fork_counts) && merged > ours && merged > theirs).then(|| {
                let (line, excerpt) = numbered[index];
                DuplicatedBlock {
                    line,
                    excerpt: excerpt.to_string(),
                    merged,
                    ours,
                    theirs,
                }
            })
        })
}

fn significant_lines(text: &str) -> Vec<(usize, &str)> {
    text.lines()
        .enumerate()
        .map(|(index, line)| (index + 1, line.trim()))
        .filter(|(_, line)| {
            !line
                .chars()
                .all(|c| matches!(c, '{' | '}' | '(' | ')' | '[' | ']' | ';' | ','))
        })
        .collect()
}

fn window_counts<'a>(lines: &'a [&'a str]) -> std::collections::HashMap<&'a [&'a str], usize> {
    let mut counts = std::collections::HashMap::new();
    for window in lines.windows(DUPLICATION_WINDOW) {
        *counts.entry(window).or_insert(0) += 1;
    }
    counts
}

fn resolve_conflict_regions(merged: &str) -> String {
    #[derive(Clone, Copy)]
    enum Region {
        Body,
        Ours,
        Original,
        Theirs,
    }

    let mut out = String::with_capacity(merged.len());
    let mut state = Region::Body;
    let mut ours = String::new();
    let mut theirs = String::new();
    let mut insertion_only = false;
    for line in merged.split_inclusive('\n') {
        let bare = line.trim_end_matches(['\n', '\r']);
        match state {
            Region::Body => {
                if is_marker(bare, '<') {
                    state = Region::Ours;
                    ours.clear();
                    theirs.clear();
                    insertion_only = false;
                } else {
                    out.push_str(line);
                }
            }
            Region::Ours => {
                if is_marker(bare, '|') {
                    state = Region::Original;
                    insertion_only = true;
                } else if is_marker(bare, '=') {
                    state = Region::Theirs;
                } else {
                    ours.push_str(line);
                }
            }
            Region::Original => {
                if is_marker(bare, '=') {
                    state = Region::Theirs;
                } else {
                    insertion_only = false;
                }
            }
            Region::Theirs => {
                if is_marker(bare, '>') {
                    if insertion_only {
                        out.push_str(&union_of_insertions(&ours, &theirs));
                    } else {
                        out.push_str(&ours);
                    }
                    state = Region::Body;
                } else {
                    theirs.push_str(line);
                }
            }
        }
    }
    if !matches!(state, Region::Body) {
        out.push_str(&ours);
    }
    out
}

fn union_of_insertions(ours: &str, theirs: &str) -> String {
    let mut wanted = theirs.split_inclusive('\n').map(bare_line).peekable();
    for line in ours.split_inclusive('\n').map(bare_line) {
        if wanted.peek() == Some(&line) {
            wanted.next();
        }
    }
    if wanted.peek().is_none() {
        return ours.to_string();
    }
    let mut out = String::with_capacity(ours.len() + theirs.len());
    out.push_str(ours);
    out.push_str(theirs);
    out
}

fn bare_line(line: &str) -> &str {
    line.trim_end_matches(['\n', '\r'])
}

fn is_marker(line: &str, marker: char) -> bool {
    let mut chars = line.chars();
    for _ in 0..MARKER_LEN {
        if chars.next() != Some(marker) {
            return false;
        }
    }
    matches!(chars.next(), None | Some(' '))
}

#[derive(Debug, Default)]
struct ConflictRegion<'a> {
    ours: Vec<&'a str>,
    original: Vec<&'a str>,
    theirs: Vec<&'a str>,
}

fn conflict_regions(merged: &str) -> Vec<ConflictRegion<'_>> {
    #[derive(Clone, Copy)]
    enum Region {
        Body,
        Ours,
        Original,
        Theirs,
    }

    let mut regions = Vec::new();
    let mut current = ConflictRegion::default();
    let mut state = Region::Body;
    for line in merged.split_inclusive('\n') {
        let bare = line.trim_end_matches(['\n', '\r']);
        match state {
            Region::Body => {
                if is_marker(bare, '<') {
                    state = Region::Ours;
                }
            }
            Region::Ours => {
                if is_marker(bare, '|') {
                    state = Region::Original;
                } else if is_marker(bare, '=') {
                    state = Region::Theirs;
                } else {
                    current.ours.push(bare);
                }
            }
            Region::Original => {
                if is_marker(bare, '=') {
                    state = Region::Theirs;
                } else {
                    current.original.push(bare);
                }
            }
            Region::Theirs => {
                if is_marker(bare, '>') {
                    regions.push(std::mem::take(&mut current));
                    state = Region::Body;
                } else {
                    current.theirs.push(bare);
                }
            }
        }
    }
    regions
}

fn region_holds_incoming(region: &ConflictRegion<'_>) -> bool {
    let mut wanted = region.theirs.iter().peekable();
    let mut extra: Vec<&str> = Vec::new();
    for line in &region.ours {
        if wanted.peek() == Some(&line) {
            wanted.next();
        } else {
            extra.push(line);
        }
    }
    if wanted.peek().is_some() {
        return false;
    }
    let removed: BTreeSet<&str> = region
        .original
        .iter()
        .filter(|line| !region.theirs.contains(line))
        .copied()
        .collect();
    !extra.iter().any(|line| removed.contains(line))
}

pub fn holds_incoming_side(sides: &MergeSides) -> bool {
    holds_incoming_side_within(sides, MergeDeadline::NONE)
        .expect("a merge without a deadline cannot expire")
}

fn holds_incoming_side_within(sides: &MergeSides, deadline: MergeDeadline) -> Result<bool, String> {
    if assess_whole_file_restore_within(sides, deadline)? != RestoreVerdict::Lossless {
        return Ok(false);
    }
    let (Some(base), Some(ours), Some(theirs)) = (
        sides.base.mergeable(),
        sides.ours.mergeable(),
        sides.theirs.mergeable(),
    ) else {
        return Ok(false);
    };
    let preview = merge_preview(base, ours, theirs);
    deadline.check("three-way merge (incoming side)")?;
    Ok(match preview {
        MergePreview::Clean(_) => true,
        MergePreview::Conflicted { text, .. } => {
            conflict_regions(&text).iter().all(region_holds_incoming)
        }
    })
}

pub fn paths_holding_incoming_side(
    jj: &JjEnv,
    store: &Path,
    base_rev: &str,
    ours_rev: &str,
    theirs_rev: &str,
    paths: &[String],
) -> Result<BTreeSet<String>, String> {
    if paths.is_empty() {
        return Ok(BTreeSet::new());
    }
    let deadline = jj.merge_deadline();
    let mut held = BTreeSet::new();
    for (path, sides) in read_sides_for_paths(jj, store, base_rev, ours_rev, theirs_rev, paths) {
        deadline.check("resolution assessment")?;
        match sides {
            Ok(sides) => {
                if holds_incoming_side_within(&sides, deadline)? {
                    held.insert(path);
                }
            }
            Err(error) if is_jj_timeout_error(&error) => return Err(error),
            Err(_) => {}
        }
    }
    Ok(held)
}

fn count_conflict_regions(merged: &str) -> usize {
    merged
        .lines()
        .filter(|line| is_marker(line.trim_end_matches('\r'), '<'))
        .count()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DroppedWork {
    pub candidate: String,
    pub diff: String,
    pub added_lines: usize,
    pub hunks: usize,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestoreVerdict {
    Lossless,
    Lossy(DroppedWork),
    NotAssessed(String),
}

pub fn assess_whole_file_restore(sides: &MergeSides) -> RestoreVerdict {
    assess_whole_file_restore_within(sides, MergeDeadline::NONE)
        .expect("a merge without a deadline cannot expire")
}

fn assess_whole_file_restore_within(
    sides: &MergeSides,
    deadline: MergeDeadline,
) -> Result<RestoreVerdict, String> {
    deadline.check("three-way merge")?;
    if let FileContent::Absent = sides.theirs {
        return Ok(RestoreVerdict::NotAssessed(
            "the incoming change deletes this path; keeping your committed version is a decision \
             no line-wise merge can make for you"
                .to_string(),
        ));
    }
    if let FileContent::Absent = sides.ours {
        return Ok(RestoreVerdict::NotAssessed(
            "your branch deletes this path while the incoming change still edits it; the replay \
             would restore your deletion whole"
                .to_string(),
        ));
    }
    let (Some(base), Some(ours), Some(theirs)) = (
        sides.base.mergeable(),
        sides.ours.mergeable(),
        sides.theirs.mergeable(),
    ) else {
        return Ok(RestoreVerdict::NotAssessed(
            "one side of this path is not UTF-8 text, so it cannot be merged line-wise".to_string(),
        ));
    };
    let candidate = completion_candidate_within(base, ours, theirs, deadline)?;
    if same_ignoring_one_trailing_newline(&candidate, ours) {
        return Ok(RestoreVerdict::Lossless);
    }
    deadline.check("three-way merge (dropped work)")?;
    Ok(RestoreVerdict::Lossy(describe_drop(ours, &candidate)))
}

// WHY: diffy writes a newline before a marker when the side above lacks one, so a conflict at
// end of file gains a byte the committed tip never had.
fn same_ignoring_one_trailing_newline(a: &str, b: &str) -> bool {
    a == b || a.strip_suffix('\n') == Some(b) || b.strip_suffix('\n') == Some(a)
}

pub fn create_patch_body(from: &str, to: &str) -> String {
    diffy::create_patch(from, to)
        .to_string()
        .lines()
        .skip_while(|line| line.starts_with("--- ") || line.starts_with("+++ "))
        .collect::<Vec<_>>()
        .join("\n")
}

fn describe_drop(ours: &str, candidate: &str) -> DroppedWork {
    let diff = create_patch_body(ours, candidate);
    let body: Vec<&str> = diff.lines().collect();
    let added_lines = body
        .iter()
        .filter(|line| line.starts_with('+') && !line.starts_with("+++"))
        .count();
    let hunks = body.iter().filter(|line| line.starts_with("@@")).count();
    DroppedWork {
        candidate: candidate.to_string(),
        diff,
        added_lines,
        hunks,
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PathAssessment {
    pub path: String,
    pub verdict: RestoreVerdict,
}

pub fn read_sides_for_paths(
    jj: &JjEnv,
    store: &Path,
    base_rev: &str,
    ours_rev: &str,
    theirs_rev: &str,
    paths: &[String],
) -> Vec<(String, Result<MergeSides, String>)> {
    if paths.is_empty() {
        return Vec::new();
    }
    let revs = [base_rev, ours_rev, theirs_rev];
    match commits_in_process(store, &revs) {
        Some(commits) => read_sides_in_process(jj, store, revs, &commits, paths),
        None => read_sides_via_cli(jj, store, base_rev, ours_rev, theirs_rev, paths),
    }
}

pub(super) fn read_sides_via_cli(
    jj: &JjEnv,
    store: &Path,
    base_rev: &str,
    ours_rev: &str,
    theirs_rev: &str,
    paths: &[String],
) -> Vec<(String, Result<MergeSides, String>)> {
    let probe = |rev: &str| {
        paths_present_at(jj, store, rev, paths)
            .map_err(|error| format!("could not list files at {rev}: {error}"))
    };
    // WHY: reading a failed probe as an empty revision merges against an empty base, which
    // certifies a lossy whole-file restore as lossless.
    let (base_present, ours_present, theirs_present) =
        match combine_presence(probe(base_rev), probe(ours_rev), probe(theirs_rev)) {
            Ok(present) => present,
            Err(error) => {
                return paths
                    .iter()
                    .map(|path| (path.clone(), Err(error.clone())))
                    .collect()
            }
        };

    paths
        .iter()
        .map(|path| {
            let sides = (|| {
                Ok(MergeSides {
                    base: file_at_revision(jj, store, base_rev, path, &base_present)?,
                    ours: file_at_revision(jj, store, ours_rev, path, &ours_present)?,
                    theirs: file_at_revision(jj, store, theirs_rev, path, &theirs_present)?,
                })
            })();
            (path.clone(), sides)
        })
        .collect()
}

fn commits_in_process(store: &Path, revs: &[&str]) -> Option<Vec<Commit>> {
    let ids = revs
        .iter()
        .map(|rev| CommitId::try_from_hex(rev).filter(|_| !rev.is_empty()))
        .collect::<Option<Vec<_>>>()?;
    let workspace = crate::load_workspace(store)
        .map_err(|error| log::debug!("merge sides are read through jj: {error}"))
        .ok()?;
    let commits = workspace.repo_loader().store().clone();
    ids.iter()
        .map(|id| commits.get_commit(id))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| log::debug!("merge sides are read through jj: {error}"))
        .ok()
}

fn read_sides_in_process(
    jj: &JjEnv,
    store: &Path,
    revs: [&str; 3],
    commits: &[Commit],
    paths: &[String],
) -> Vec<(String, Result<MergeSides, String>)> {
    let deadline = jj.merge_deadline();
    futures::executor::block_on(async {
        let mut read = Vec::with_capacity(paths.len());
        for path in paths {
            let sides = sides_in_process(jj, store, revs, commits, path, deadline).await;
            read.push((path.clone(), sides));
        }
        read
    })
}

async fn sides_in_process(
    jj: &JjEnv,
    store: &Path,
    revs: [&str; 3],
    commits: &[Commit],
    path: &str,
    deadline: MergeDeadline,
) -> Result<MergeSides, String> {
    Ok(MergeSides {
        base: side_in_process(jj, store, revs[0], &commits[0], path, deadline).await?,
        ours: side_in_process(jj, store, revs[1], &commits[1], path, deadline).await?,
        theirs: side_in_process(jj, store, revs[2], &commits[2], path, deadline).await?,
    })
}

async fn side_in_process(
    jj: &JjEnv,
    store: &Path,
    rev: &str,
    commit: &Commit,
    path: &str,
    deadline: MergeDeadline,
) -> Result<FileContent, String> {
    const CTX: &str = "file read (merge preview)";
    deadline.check(CTX)?;
    let via_jj = || {
        let present = paths_present_at(jj, store, rev, &[path.to_string()])?;
        file_at_revision(jj, store, rev, path, &present)
    };
    let Ok(repo_path) = RepoPathBuf::from_internal_string(path) else {
        return via_jj();
    };
    let value = commit
        .tree()
        .path_value(&repo_path)
        .await
        .map_err(|error| format!("read `{path}` at {rev}: {error}"))?;
    match value.as_resolved() {
        Some(None) | Some(Some(TreeValue::Tree(_))) => Ok(FileContent::Absent),
        Some(Some(TreeValue::File { id, .. })) => {
            let bytes = read_file_bytes(commit.store(), &repo_path, id, || deadline.check(CTX))
                .await
                .map_err(|error| format!("read `{path}` at {rev}: {error}"))?;
            Ok(FileContent::from_bytes(bytes))
        }
        _ => via_jj(),
    }
}

pub(super) async fn read_file_bytes(
    store: &Arc<jj_lib::store::Store>,
    path: &RepoPath,
    id: &FileId,
    check: impl Fn() -> Result<(), String>,
) -> Result<Vec<u8>, String> {
    let mut reader = store
        .read_file(path, id)
        .await
        .map_err(|error| error.to_string())?;
    let mut bytes = Vec::new();
    let mut chunk = [0u8; 65536];
    loop {
        check()?;
        let count = reader
            .read(&mut chunk)
            .await
            .map_err(|error| error.to_string())?;
        if count == 0 {
            return Ok(bytes);
        }
        bytes.extend_from_slice(&chunk[..count]);
    }
}

#[allow(clippy::type_complexity)]
fn combine_presence(
    base: Result<BTreeSet<String>, String>,
    ours: Result<BTreeSet<String>, String>,
    theirs: Result<BTreeSet<String>, String>,
) -> Result<(BTreeSet<String>, BTreeSet<String>, BTreeSet<String>), String> {
    match (base, ours, theirs) {
        (Ok(base), Ok(ours), Ok(theirs)) => Ok((base, ours, theirs)),
        (base, ours, theirs) => Err(format!(
            "this path could not be merged: {}",
            [base.err(), ours.err(), theirs.err()]
                .into_iter()
                .flatten()
                .collect::<Vec<_>>()
                .join("; ")
        )),
    }
}

pub fn assess_paths(
    jj: &JjEnv,
    store: &Path,
    base_rev: &str,
    ours_rev: &str,
    theirs_rev: &str,
    paths: &[String],
) -> Vec<PathAssessment> {
    let deadline = jj.merge_deadline();
    read_sides_for_paths(jj, store, base_rev, ours_rev, theirs_rev, paths)
        .into_iter()
        .map(|(path, sides)| PathAssessment {
            path,
            verdict: match sides
                .and_then(|sides| assess_whole_file_restore_within(&sides, deadline))
            {
                Ok(verdict) => verdict,
                Err(error) => RestoreVerdict::NotAssessed(error),
            },
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Carried {
    Unchanged,
    Merged(String),
    Conflicted { text: String, regions: usize },
    DeletionOutpaced,
    Unjudged(String),
}

pub fn carry_resolution(
    resolved_against: &FileContent,
    committed: &FileContent,
    destination: &FileContent,
) -> Carried {
    match (resolved_against, destination) {
        (FileContent::Text(before), FileContent::Text(now)) if before == now => {
            return Carried::Unchanged
        }
        (FileContent::Absent, FileContent::Absent) => return Carried::Unchanged,
        _ => {}
    }
    if let FileContent::Absent = destination {
        return Carried::Unjudged(
            "the base deleted this path after your resolution was made, so there is no newer \
             version to carry your resolution onto"
                .to_string(),
        );
    }
    if let FileContent::Absent = committed {
        return Carried::DeletionOutpaced;
    }
    let (Some(base), Some(ours), Some(theirs)) = (
        resolved_against.mergeable(),
        committed.mergeable(),
        destination.mergeable(),
    ) else {
        return Carried::Unjudged(
            "one side of this path is not UTF-8 text, and the base has changed it since your \
             resolution was made"
                .to_string(),
        );
    };
    match merge_preview(base, ours, theirs) {
        MergePreview::Clean(text) => Carried::Merged(text),
        MergePreview::Conflicted { text, regions } => Carried::Conflicted { text, regions },
    }
}

pub fn carry_paths(
    jj: &JjEnv,
    store: &Path,
    resolved_against: &str,
    committed: &str,
    destination: &str,
    paths: &[String],
) -> Vec<(String, Result<Carried, String>)> {
    let sides = read_sides_for_paths(jj, store, resolved_against, committed, destination, paths);
    let needs_probe: Vec<String> = sides
        .iter()
        .filter(|(_, sides)| {
            sides.as_ref().is_ok_and(|sides| {
                matches!(sides.base, FileContent::Binary)
                    || matches!(sides.theirs, FileContent::Binary)
            })
        })
        .map(|(path, _)| path.clone())
        .collect();
    let binary_changed = if needs_probe.is_empty() {
        Ok(BTreeSet::new())
    } else {
        paths_mentioned_in_diff(jj, store, resolved_against, destination, &needs_probe)
    };
    let deadline = jj.merge_deadline();
    sides
        .into_iter()
        .map(|(path, sides)| {
            let carried = sides.and_then(|sides| {
                deadline.check("resolution carry")?;
                if needs_probe.contains(&path) {
                    let changed = binary_changed.as_ref().map_err(Clone::clone)?;
                    if !changed.contains(&path) {
                        return Ok(Carried::Unchanged);
                    }
                }
                Ok(carry_resolution(&sides.base, &sides.ours, &sides.theirs))
            });
            (path, carried)
        })
        .collect()
}

pub fn paths_changed_between(
    jj: &JjEnv,
    store: &Path,
    from: &str,
    to: &str,
    paths: &[String],
) -> Result<BTreeSet<String>, String> {
    if paths.is_empty() || from == to {
        return Ok(BTreeSet::new());
    }
    let mut args = vec![
        "diff",
        "--ignore-working-copy",
        "--name-only",
        "--from",
        from,
        "--to",
        to,
        "--",
    ];
    args.extend(paths.iter().map(String::as_str));
    let listed = jj.run(store, &args, "jj diff --name-only (re-resolved paths)")?;
    let named: BTreeSet<&str> = listed.lines().map(str::trim).collect();
    Ok(paths
        .iter()
        .filter(|path| named.contains(path.as_str()))
        .cloned()
        .collect())
}

pub fn paths_changed(
    jj: &JjEnv,
    store: &Path,
    from: &str,
    to: &str,
) -> Result<BTreeSet<String>, String> {
    if from == to {
        return Ok(BTreeSet::new());
    }
    let listed = jj.run(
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
        "jj diff --name-only (changed paths)",
    )?;
    Ok(listed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .map(str::to_string)
        .collect())
}

pub fn commits_contained_in(
    jj: &JjEnv,
    store: &Path,
    commits: &[String],
    head: &str,
) -> Result<BTreeSet<String>, String> {
    let is_commit_id = |id: &str| !id.is_empty() && id.bytes().all(|byte| byte.is_ascii_hexdigit());
    let asked: Vec<&String> = commits.iter().filter(|id| is_commit_id(id)).collect();
    if asked.is_empty() || !is_commit_id(head) {
        return Ok(BTreeSet::new());
    }
    let union = asked
        .iter()
        .map(|id| format!("present({id})"))
        .collect::<Vec<_>>()
        .join(" | ");
    let revset = format!("({union}) & ::{head}");
    let listed = jj.run(
        store,
        &[
            "log",
            "--no-graph",
            "--ignore-working-copy",
            "-r",
            &revset,
            "-T",
            "commit_id ++ \"\\n\"",
        ],
        "jj log (commits a head contains)",
    )?;
    let contained: Vec<&str> = listed
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .collect();
    Ok(asked
        .into_iter()
        .filter(|id| contained.iter().any(|full| full.starts_with(id.as_str())))
        .cloned()
        .collect())
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IncomingCommit {
    pub id: String,
    pub subject: String,
}

pub fn commits_changing_path(
    jj: &JjEnv,
    store: &Path,
    from: &str,
    to: &str,
    path: &str,
) -> Result<Vec<IncomingCommit>, String> {
    const TEMPLATE: &str = "commit_id.short() ++ \"\\x1f\" ++ description.first_line() ++ \"\\n\"";
    let quoted = path.replace('\\', "\\\\").replace('"', "\\\"");
    let revset = format!("{from}..{to} & files(root-file:\"{quoted}\")");
    let listed = jj.run(
        store,
        &[
            "log",
            "--no-graph",
            "--ignore-working-copy",
            "-r",
            &revset,
            "-T",
            TEMPLATE,
        ],
        "jj log (commits changing a path)",
    )?;
    Ok(listed
        .lines()
        .filter_map(|line| {
            let (id, subject) = line.split_once('\u{1f}')?;
            let id = id.trim();
            (!id.is_empty()).then(|| IncomingCommit {
                id: id.to_string(),
                subject: subject.trim().to_string(),
            })
        })
        .collect())
}

// WHY: a substring match, so a rename's rendering mentions both its ends; a doubtful mention must
// refuse the whole-file restore rather than license it.
fn paths_mentioned_in_diff(
    jj: &JjEnv,
    store: &Path,
    from: &str,
    to: &str,
    paths: &[String],
) -> Result<BTreeSet<String>, String> {
    let mut args = vec![
        "diff",
        "--ignore-working-copy",
        "--summary",
        "--from",
        from,
        "--to",
        to,
        "--",
    ];
    args.extend(paths.iter().map(String::as_str));
    let summary = jj
        .run(store, &args, "jj diff --summary (resolution carry probe)")
        .map_err(|error| format!("could not tell whether the base changed this path: {error}"))?;
    Ok(paths
        .iter()
        .filter(|path| summary.lines().any(|line| line.contains(path.as_str())))
        .cloned()
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn text(value: &str) -> FileContent {
        FileContent::Text(value.to_string())
    }

    #[test]
    fn a_destination_still_at_the_resolved_side_takes_the_resolution_whole() {
        let resolved_against = text("head\nA\n");
        assert_eq!(
            carry_resolution(&resolved_against, &text("head\nA\nX\n"), &resolved_against),
            Carried::Unchanged
        );
        assert_eq!(
            carry_resolution(&FileContent::Absent, &text("new\n"), &FileContent::Absent),
            Carried::Unchanged
        );
    }

    #[test]
    fn a_destination_change_away_from_the_resolution_is_merged_in() {
        let carried = carry_resolution(
            &text("head\nbody\nA\n"),
            &text("head\nbody\nA\nX\n"),
            &text("B\nhead\nbody\nA\n"),
        );
        assert_eq!(
            carried,
            Carried::Merged("B\nhead\nbody\nA\nX\n".to_string())
        );
    }

    #[test]
    fn a_destination_change_in_the_resolved_region_is_a_new_conflict() {
        let carried = carry_resolution(
            &text("head\nA\n"),
            &text("head\nA\nX\n"),
            &text("head\nA\nB\n"),
        );
        let Carried::Conflicted { text, regions } = carried else {
            panic!("same-spot appends cannot both be kept by a line merge: {carried:?}");
        };
        assert_eq!(regions, 1);
        assert!(text.contains("X") && text.contains("B"), "{text}");
    }

    #[test]
    fn a_deletion_or_binary_side_that_changed_is_unjudged() {
        assert!(matches!(
            carry_resolution(&text("a\n"), &text("a\nb\n"), &FileContent::Absent),
            Carried::Unjudged(_)
        ));
        assert_eq!(
            carry_resolution(&text("a\n"), &FileContent::Absent, &text("a\nc\n")),
            Carried::DeletionOutpaced,
            "a deletion the destination edited past is named as such, not as unjudgeable"
        );
        assert_eq!(
            carry_resolution(&text("a\n"), &FileContent::Absent, &text("a\n")),
            Carried::Unchanged,
            "a deletion made against the destination's own version lands"
        );
        assert!(matches!(
            carry_resolution(
                &FileContent::Binary,
                &FileContent::Binary,
                &FileContent::Binary
            ),
            Carried::Unjudged(_)
        ));
    }

    fn sides(base: &str, ours: &str, theirs: &str) -> MergeSides {
        MergeSides {
            base: FileContent::Text(base.to_string()),
            ours: FileContent::Text(ours.to_string()),
            theirs: FileContent::Text(theirs.to_string()),
        }
    }

    #[test]
    fn the_marker_length_this_module_parses_is_the_one_diffy_writes() {
        let merged = diffy::merge("a\n", "x\n", "y\n").unwrap_err();
        assert!(
            merged.contains(&format!("{} ours\n", "<".repeat(MARKER_LEN))),
            "unexpected marker shape: {merged}"
        );
        assert!(merged.contains(&format!("{} original\n", "|".repeat(MARKER_LEN))));
    }

    #[test]
    fn incoming_work_outside_the_conflict_is_named_as_dropped() {
        let base = "header\ncontested\nbody\nbody\nbody\n";
        let ours = "header\nours-resolution\nbody\nbody\nbody\n";
        let theirs = "header\ntheirs-line\nbody\nbody\nbody\ntimeout_secs: 30\nretries: 3\n";

        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&sides(base, ours, theirs))
        else {
            panic!("a restore that discards the incoming block must be reported as lossy");
        };
        assert!(
            dropped.candidate.contains("timeout_secs: 30"),
            "the candidate carries the incoming block: {}",
            dropped.candidate
        );
        assert!(
            dropped.candidate.contains("ours-resolution")
                && !dropped.candidate.contains("theirs-line"),
            "and keeps the branch's own resolution inside the conflict: {}",
            dropped.candidate
        );
        assert!(
            !dropped.candidate.contains("<<<<<<<"),
            "the candidate is directly committable, so it carries no markers: {}",
            dropped.candidate
        );
        assert!(
            dropped.diff.contains("+timeout_secs: 30") && dropped.diff.contains("+retries: 3"),
            "the diff names exactly the dropped work: {}",
            dropped.diff
        );
        assert_eq!(dropped.added_lines, 2);
        assert_eq!(dropped.hunks, 1);
    }

    #[test]
    fn committing_the_candidate_makes_the_same_restore_lossless() {
        let base = "header\nbody\n";
        let ours = "header\nours-resolution\nbody\n";
        let theirs = "header\ntheirs-line\nbody\ntail\n";

        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&sides(base, ours, theirs))
        else {
            panic!("expected a lossy verdict to remedy");
        };
        assert_eq!(
            assess_whole_file_restore(&sides(base, &dropped.candidate, theirs)),
            RestoreVerdict::Lossless,
            "the remedy the resource hands out must satisfy the invariant it is measured by"
        );
    }

    #[test]
    fn multiple_conflict_regions_all_collapse_to_ours() {
        let base = "1\n2\n3\n4\n5\n";
        let ours = "1\nOURS-A\n3\nOURS-B\n5\n";
        let theirs = "1\nTHEIRS-A\n3\nTHEIRS-B\n5\n";
        let merged = merge_preview(base, ours, theirs);
        assert_eq!(merged.regions(), 2, "two disjoint regions: {merged:?}");
        assert_eq!(resolve_conflict_regions(merged.text()), ours);
    }

    #[test]
    fn marker_shaped_content_inside_a_side_is_preserved() {
        let scaffolding = format!("{} example\n", "<".repeat(MARKER_LEN));
        let merged = format!(
            "keep\n{} ours\n{scaffolding}mine\n{} original\nbase\n{}\ntheirs\n{} theirs\ntail\n",
            "<".repeat(MARKER_LEN),
            "|".repeat(MARKER_LEN),
            "=".repeat(MARKER_LEN),
            ">".repeat(MARKER_LEN),
        );
        assert_eq!(
            resolve_conflict_regions(&merged),
            format!("keep\n{scaffolding}mine\ntail\n")
        );
    }

    #[test]
    fn a_conflict_at_end_of_file_without_a_trailing_newline_is_not_a_false_positive() {
        let verdict = assess_whole_file_restore(&sides("a\nb", "a\nours", "a\nours"));
        assert_eq!(verdict, RestoreVerdict::Lossless);
    }

    #[test]
    fn a_region_running_to_end_of_file_collapses_to_ours() {
        let merged = format!(
            "head\n{} ours\nmine\n{} original\nbase\n{}\ntheirs\n{} theirs\n",
            "<".repeat(MARKER_LEN),
            "|".repeat(MARKER_LEN),
            "=".repeat(MARKER_LEN),
            ">".repeat(MARKER_LEN),
        );
        assert_eq!(resolve_conflict_regions(&merged), "head\nmine\n");
    }

    #[test]
    fn a_same_spot_insertion_on_both_sides_is_never_resolved_as_ours_alone() {
        let (base, ours, theirs) = ("A\n", "X\nA\n", "Y\nA\n");
        assert!(
            matches!(
                merge_preview(base, ours, theirs),
                MergePreview::Conflicted { regions: 1, .. }
            ),
            "two insertions at one spot are a conflict to the line merge"
        );
        assert_eq!(completion_candidate(base, ours, theirs), "X\nY\nA\n");

        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&sides(base, ours, theirs))
        else {
            panic!("a tip without the incoming insertion cannot be lossless");
        };
        assert!(dropped.diff.contains("+Y"), "{}", dropped.diff);
        assert_eq!((dropped.added_lines, dropped.hunks), (1, 1));
        assert_eq!(
            assess_whole_file_restore(&sides(base, &dropped.candidate, theirs)),
            RestoreVerdict::Lossless,
            "committing the candidate is the remedy, so it has to satisfy the invariant"
        );
    }

    #[test]
    fn an_incoming_block_the_tip_holds_at_another_offset_is_not_inserted_again() {
        let incoming_fn =
            "#[test]\nfn the_uninstall_directive_is_additive() {\n    assert!(additive());\n}\n";
        let base = "mod tests {\nfn existing() {\n}\n\nfn tail() {\n}\n}\n";
        let theirs =
            format!("mod tests {{\nfn existing() {{\n}}\n\n{incoming_fn}\nfn tail() {{\n}}\n}}\n");
        let branch_lines: String = (0..60).map(|n| format!("fn branch_{n}() {{}}\n")).collect();
        let tip = format!(
            "mod tests {{\nfn existing() {{\n}}\n\nfn tail() {{\n}}\n{branch_lines}\n{incoming_fn}}}\n"
        );
        assert_eq!(
            completion_candidate(base, &tip, &theirs),
            tip,
            "the candidate never re-inserts a block the tip already holds"
        );
        assert_eq!(
            assess_whole_file_restore(&sides(base, &tip, &theirs)),
            RestoreVerdict::Lossless
        );
    }

    #[test]
    fn a_registration_the_tip_holds_in_one_list_of_two_is_still_missing_from_the_other() {
        let base = "lineage_a![\n    one!(),\n];\nlineage_b![\n    one!(),\n];\n";
        let theirs =
            "lineage_a![\n    one!(),\n    two!(),\n];\nlineage_b![\n    one!(),\n    two!(),\n];\n";
        let tip = "lineage_a![\n    one!(),\n    two!(),\n];\nlineage_b![\n    one!(),\n];\n";
        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&sides(base, tip, theirs))
        else {
            panic!("lineage_b's registration is missing");
        };
        assert_eq!(dropped.candidate, theirs);
        assert_eq!(dropped.added_lines, 1, "{}", dropped.diff);
    }

    #[test]
    fn a_block_of_lines_the_base_already_had_is_never_read_as_held_elsewhere() {
        let base = "a\n}\nb\n";
        let theirs = "a\n}\nb\n}\n";
        let tip = "a\n}\nb\nmine\n";
        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&sides(base, tip, theirs))
        else {
            panic!("the incoming brace is not proven held");
        };
        assert!(dropped.diff.contains("+}"), "{}", dropped.diff);
    }

    #[test]
    fn the_union_of_two_insertions_keeps_each_block_whole() {
        assert_eq!(
            union_of_insertions("fn a() {\n}\n", "fn b() {\n}\n"),
            "fn a() {\n}\nfn b() {\n}\n"
        );
    }

    #[test]
    fn an_unresolved_tip_is_lossy() {
        let RestoreVerdict::Lossy(dropped) =
            assess_whole_file_restore(&sides("a\nb\nc\n", "a\nb\nc\n", "a\nb\nc\nincoming\n"))
        else {
            panic!("a tip carrying none of the incoming change cannot be lossless");
        };
        assert!(dropped.diff.contains("+incoming"), "{}", dropped.diff);
    }

    #[test]
    fn an_absent_or_binary_side_is_reported_rather_than_mangled() {
        let deleted_by_them = MergeSides {
            base: FileContent::Text("a\n".into()),
            ours: FileContent::Text("a\nmine\n".into()),
            theirs: FileContent::Absent,
        };
        assert!(matches!(
            assess_whole_file_restore(&deleted_by_them),
            RestoreVerdict::NotAssessed(reason) if reason.contains("deletes this path")
        ));

        let deleted_by_us = MergeSides {
            base: FileContent::Text("a\n".into()),
            ours: FileContent::Absent,
            theirs: FileContent::Text("a\ntheirs\n".into()),
        };
        assert!(matches!(
            assess_whole_file_restore(&deleted_by_us),
            RestoreVerdict::NotAssessed(reason) if reason.contains("your branch deletes")
        ));

        let binary = MergeSides {
            base: FileContent::Binary,
            ours: FileContent::Text("a\n".into()),
            theirs: FileContent::Text("b\n".into()),
        };
        assert!(matches!(
            assess_whole_file_restore(&binary),
            RestoreVerdict::NotAssessed(reason) if reason.contains("not UTF-8")
        ));
    }

    #[test]
    fn a_failed_presence_probe_refuses_rather_than_reporting_an_empty_revision() {
        let ok = || Ok(BTreeSet::from(["a.rs".to_string()]));

        let base_failed = combine_presence(
            Err("could not list files at base: store unavailable".to_string()),
            ok(),
            ok(),
        );
        let error = base_failed.expect_err("a failed base probe cannot yield file state");
        assert!(error.contains("store unavailable"), "{error}");

        let two_failed = combine_presence(
            Err("base probe died".to_string()),
            ok(),
            Err("theirs probe died".to_string()),
        )
        .expect_err("still an error");
        assert!(
            two_failed.contains("base probe died") && two_failed.contains("theirs probe died"),
            "{two_failed}"
        );

        let all_answered = combine_presence(ok(), ok(), ok()).expect("three answers combine");
        assert_eq!(all_answered.0, BTreeSet::from(["a.rs".to_string()]));
    }

    #[test]
    fn an_empty_but_successful_probe_still_means_absent() {
        let empty: Result<BTreeSet<String>, String> = Ok(BTreeSet::new());
        let combined = combine_presence(empty, Ok(BTreeSet::new()), Ok(BTreeSet::new()))
            .expect("an empty answer is an answer");
        assert!(combined.0.is_empty());
    }

    #[test]
    fn a_tip_that_already_carries_the_incoming_insertion_holds_both_sides() {
        let base = "head\ntail\n";
        let ours = "head\nincoming-0288\nmine-0289\ntail\n";
        let theirs = "head\nincoming-0288\ntail\n";
        assert!(
            matches!(
                merge_preview(base, ours, theirs),
                MergePreview::Conflicted { .. }
            ),
            "the line merge cannot see the resolution, which is the whole defect"
        );
        assert!(holds_incoming_side(&sides(base, ours, theirs)));
    }

    #[test]
    fn a_one_sided_tip_at_a_shared_insertion_point_is_lossy_and_does_not_hold_both_sides() {
        let one_sided = sides("head\n", "head\nX\n", "head\nA\n");
        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&one_sided) else {
            panic!("keeping only the branch's append drops the incoming one");
        };
        assert!(dropped.diff.contains("+A"), "{}", dropped.diff);
        assert!(!holds_incoming_side(&one_sided));
    }

    #[test]
    fn a_one_sided_tip_of_a_replacement_is_lossless_yet_does_not_hold_both_sides() {
        let one_sided = sides("head\nv1\n", "head\nX\n", "head\nA\n");
        assert_eq!(
            assess_whole_file_restore(&one_sided),
            RestoreVerdict::Lossless
        );
        assert!(!holds_incoming_side(&one_sided));
    }

    #[test]
    fn a_tip_keeping_a_line_the_incoming_side_deleted_does_not_hold_it() {
        let base = "a\nb\nc\n";
        let theirs = "a\nc\n";
        assert!(!holds_incoming_side(&sides(base, "a\nb\nY\nc\n", theirs)));
        assert!(holds_incoming_side(&sides(base, "a\nY\nc\n", theirs)));
    }

    #[test]
    fn an_incoming_hunk_missing_outside_the_conflict_is_not_held() {
        let base = "head\nbody\n";
        let ours = "head\nA\nX\nbody\n";
        let theirs = "head\nA\nbody\nfooter\n";
        assert!(!holds_incoming_side(&sides(base, ours, theirs)));
        assert!(holds_incoming_side(&sides(
            base,
            "head\nA\nX\nbody\nfooter\n",
            theirs
        )));
    }

    #[test]
    fn an_expired_deadline_stops_the_in_process_merge_as_a_timeout() {
        let resolved = sides(
            "fn a() {}\n",
            "fn a() {}\nfn ours() {}\nfn theirs() {}\n",
            "fn a() {}\nfn theirs() {}\n",
        );
        assert_eq!(
            holds_incoming_side_within(&resolved, MergeDeadline::NONE),
            Ok(true)
        );
        let expired = MergeDeadline::at(Instant::now());
        for error in [
            holds_incoming_side_within(&resolved, expired).unwrap_err(),
            assess_whole_file_restore_within(&resolved, expired).unwrap_err(),
            completion_candidate_within("a\n", "a\nb\n", "a\nc\n", expired).unwrap_err(),
        ] {
            assert!(is_jj_timeout_error(&error), "{error}");
            assert_eq!(reconcile_failure_kind(&error), RECONCILE_TIMEOUT, "{error}");
        }
        let later = MergeDeadline::at(Instant::now() + std::time::Duration::from_secs(60));
        assert_eq!(holds_incoming_side_within(&resolved, later), Ok(true));
    }

    #[test]
    fn a_merge_that_repeats_an_incoming_block_the_branch_holds_is_named() {
        let added = "pub struct Platform {\n    pub name: String,\n    pub os: String,\n    pub arch: String,\n}\n";
        let fork = "fn kept() {}\n\nfn trimmed() {\n    assert!(one);\n    assert!(two);\n}\n";
        let theirs = format!("fn kept() {{}}\n\n{added}\nfn trimmed() {{\n    assert!(one);\n    assert!(two);\n}}\n");
        let ours = format!("fn kept() {{}}\n\nfn trimmed() {{\n    assert!(one);\n}}\n\n{added}");
        let duplicated =
            format!("fn kept() {{}}\n\n{added}\nfn trimmed() {{\n    assert!(one);\n}}\n\n{added}");
        let block = duplicated_incoming_block(fork, &ours, &theirs, &duplicated)
            .expect("the second copy is named");
        assert_eq!(
            (block.line, block.merged, block.ours, block.theirs),
            (3, 2, 1, 1)
        );
        assert_eq!(block.excerpt, "pub struct Platform {");
        assert_eq!(duplicated_incoming_block(fork, &ours, &theirs, &ours), None);
        assert_eq!(
            duplicated_incoming_block(&duplicated, &duplicated, &duplicated, &duplicated),
            None
        );
    }

    #[test]
    fn a_path_added_on_both_sides_merges_against_an_empty_base() {
        let added = |ours: &str| MergeSides {
            base: FileContent::Absent,
            ours: FileContent::Text(ours.into()),
            theirs: FileContent::Text("theirs\nshared\n".into()),
        };
        let RestoreVerdict::Lossy(dropped) = assess_whole_file_restore(&added("mine\nshared\n"))
        else {
            panic!("the incoming file's own line would be dropped");
        };
        assert!(dropped.diff.contains("+theirs"), "{}", dropped.diff);
        assert_eq!(
            assess_whole_file_restore(&added("mine\ntheirs\nshared\n")),
            RestoreVerdict::Lossless
        );
    }
}
