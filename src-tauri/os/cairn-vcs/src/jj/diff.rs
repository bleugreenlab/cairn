//! Changed-file derivation from the live jj graph and the `git diff --git`
//! parser it depends on.
use super::*;
use std::path::Path;

/// One changed file derived from the live sealed jj graph: its repo-relative
/// path, status, and `+`/`-` line counts, plus the previous path for a rename.
/// The substrate for the node `/changed` projection, which derives the changed
/// set from the graph rather than the best-effort
/// `file_changes` cache, so a just-sealed commit's file is never omitted the way
/// the decoupled async cache insert could lag or drop it (CAIRN-2101).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphFileChange {
    pub path: String,
    pub previous_path: Option<String>,
    /// `added` | `modified` | `deleted` | `renamed` — the same vocabulary the
    /// `file_changes` cache records, so the rendered table reads identically
    /// whichever source produced it.
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

/// Names changed between two immutable commits, without following renames.
/// A rename is reported as a deletion and addition so either side can
/// invalidate a proof. Invalid UTF-8 is an error, not a lossy path substitution.
pub fn immutable_changed_paths(
    jj: &JjEnv,
    repository: &Path,
    from: &str,
    to: &str,
) -> Result<Vec<String>, String> {
    let full_id =
        |id: &str| matches!(id.len(), 40 | 64) && id.bytes().all(|byte| byte.is_ascii_hexdigit());
    if !full_id(from) || !full_id(to) {
        return Err("changed-path comparison requires two immutable commit IDs".into());
    }
    let git_dir = git_backend_root(jj, repository)?;
    let output = jj.command_output(
        cairn_platform::env::git().args([
            "--no-replace-objects",
            "--git-dir",
            git_dir.as_str(),
            "diff-tree",
            "-r",
            "--no-commit-id",
            "--name-only",
            "--no-renames",
            "-z",
            from,
            to,
            "--",
        ]),
        JJ_DEFAULT_TIMEOUT,
        "git diff-tree (immutable changed paths)",
    )?;
    if !output.status.success() {
        return Err(format!(
            "git diff-tree failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    if !output.stdout.is_empty() && output.stdout.last() != Some(&0) {
        return Err("git diff-tree returned a partial path record".into());
    }
    let paths = std::str::from_utf8(&output.stdout).map_err(|e| e.to_string())?;
    Ok(paths.split_terminator('\0').map(str::to_string).collect())
}

/// The files `head` changed since it last shared history with `base`, between
/// two immutable logical coordinates, without consulting the workspace `@`
/// commit.
///
/// This is a diff between two trees, from `fork_point(base | head)` to `head`,
/// and never a diff over the revset `base..head`. jj refuses to diff a revset
/// with gaps in it, and a branch that merged its base in rather than being
/// rebased onto it has exactly that shape: its fork point is the merged base
/// commit, and the branch's own commits behind the merge do not descend from
/// it. For every range jj would accept, including a `base` that has moved past
/// the fork, the tree diff gives the same answer as the range diff did.
///
/// The error carries jj's own message, so a caller that cannot proceed can say
/// why.
pub fn logical_changed_files(
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
) -> Result<Vec<GraphFileChange>, String> {
    logical_range_patch(jj, repository, base, head).map(|patch| parse_git_diff(&patch))
}

/// The `--git` patch [`logical_changed_files`] parses, for a caller that also
/// needs its hunks ([`parse_changed_lines`]).
pub fn logical_range_patch(
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
) -> Result<String, String> {
    if !is_jj_dir(repository) {
        return Err(format!("`{}` is not a jj repository", repository.display()));
    }
    let from = format!("fork_point(({base}) | ({head}))");
    jj.run(
        repository,
        &[
            "diff",
            "--ignore-working-copy",
            "--git",
            "--from",
            &from,
            "--to",
            head,
        ],
        "jj diff --git (logical range)",
    )
}

/// The lines each file of a `--git` patch adds or modifies, numbered on the
/// new side as sorted inclusive ranges. A pure deletion is anchored to the line
/// that now follows it, so code removed from a region still touches it. A
/// deleted file has no new side and is left out.
pub fn parse_changed_lines(diff: &str) -> Vec<(String, Vec<(u32, u32)>)> {
    let mut files: Vec<(String, Vec<(u32, u32)>)> = Vec::new();
    let mut current: Option<(Option<String>, Vec<u32>, bool)> = None;
    let mut in_hunk = false;
    let mut new_line = 0u32;
    let finish = |files: &mut Vec<(String, Vec<(u32, u32)>)>,
                  done: Option<(Option<String>, Vec<u32>, bool)>| {
        let Some((Some(path), mut lines, false)) = done else {
            return;
        };
        lines.sort_unstable();
        lines.dedup();
        let mut ranges: Vec<(u32, u32)> = Vec::new();
        for line in lines {
            match ranges.last_mut() {
                Some((_, end)) if *end + 1 >= line => *end = line,
                _ => ranges.push((line, line)),
            }
        }
        if !ranges.is_empty() {
            files.push((path, ranges));
        }
    };
    for line in diff.lines() {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            finish(&mut files, current.take());
            current = Some((parse_diff_header_paths(rest).1, Vec::new(), false));
            in_hunk = false;
            continue;
        }
        let Some((path, lines, deleted)) = current.as_mut() else {
            continue;
        };
        if let Some(header) = line.strip_prefix("@@ ") {
            in_hunk = true;
            new_line = header
                .split_whitespace()
                .find_map(|part| part.strip_prefix('+'))
                .and_then(|range| range.split(',').next())
                .and_then(|start| start.parse().ok())
                .unwrap_or(1);
            continue;
        }
        if !in_hunk {
            if let Some(p) = line.strip_prefix("+++ ") {
                if p == "/dev/null" {
                    *deleted = true;
                } else {
                    *path = Some(strip_diff_prefix(p));
                }
            } else if let Some(p) = line.strip_prefix("rename to ") {
                *path = Some(unquote_diff_path(p));
            }
            continue;
        }
        match line.as_bytes().first() {
            Some(b'+') => {
                lines.push(new_line);
                new_line += 1;
            }
            Some(b'-') => lines.push(new_line.max(1)),
            Some(b'\\') => {}
            _ => new_line += 1,
        }
    }
    finish(&mut files, current.take());
    files
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RangeCommit {
    pub commit_id: String,
    pub change_id: String,
    pub description: String,
    pub author: String,
    pub timestamp: String,
    pub working_copy: bool,
}
/// Parse `jj diff --git` (standard git unified-diff) output into structured
/// per-file changes. Status comes from the rename markers and the `/dev/null`
/// side of the `---`/`+++` headers; `+`/`-` lines inside hunks are counted for
/// the line totals. Pure (no jj invocation), so the risky bit carries its own
/// unit tests.
pub fn parse_git_diff(diff: &str) -> Vec<GraphFileChange> {
    let mut files: Vec<GraphFileChange> = Vec::new();
    let mut block: Option<DiffBlock> = None;
    for line in diff.lines() {
        if let Some(rest) = line.strip_prefix("diff --git ") {
            if let Some(done) = block.take() {
                files.push(done.finish());
            }
            block = Some(DiffBlock::new(rest));
            continue;
        }
        let Some(b) = block.as_mut() else { continue };
        if line.starts_with("@@") {
            // First hunk header: everything after is content, where a leading
            // `+`/`-` is an added/removed line rather than a file header.
            b.in_hunk = true;
            continue;
        }
        if b.in_hunk {
            if line.starts_with('+') {
                b.additions += 1;
            } else if line.starts_with('-') {
                b.deletions += 1;
            }
            continue;
        }
        // Header region (before the first hunk): file-level metadata only.
        if let Some(p) = line.strip_prefix("rename from ") {
            b.renamed = true;
            b.old_path = Some(unquote_diff_path(p));
        } else if let Some(p) = line.strip_prefix("rename to ") {
            b.renamed = true;
            b.new_path = Some(unquote_diff_path(p));
        } else if line.starts_with("new file mode") {
            b.added = true;
        } else if line.starts_with("deleted file mode") {
            b.deleted = true;
        } else if let Some(p) = line.strip_prefix("--- ") {
            if p == "/dev/null" {
                b.added = true;
            } else {
                b.old_path = Some(strip_diff_prefix(p));
            }
        } else if let Some(p) = line.strip_prefix("+++ ") {
            if p == "/dev/null" {
                b.deleted = true;
            } else {
                b.new_path = Some(strip_diff_prefix(p));
            }
        }
    }
    if let Some(done) = block.take() {
        files.push(done.finish());
    }
    files
}

/// Public wrapper over [`parse_git_diff`]: turn a captured `git`/`jj diff --git`
/// patch into structured [`GraphFileChange`] rows. Lets callers outside `jj`
/// (the run-path commit barrier) record a just-sealed commit's file changes from
/// the working-copy patch captured before the seal, feeding the same
/// `file_changes` cache the write path records into.
pub fn parse_git_patch(diff: &str) -> Vec<GraphFileChange> {
    parse_git_diff(diff)
}

/// Accumulator for one `diff --git` file block while [`parse_git_diff`] scans.
struct DiffBlock {
    header_old: Option<String>,
    header_new: Option<String>,
    old_path: Option<String>,
    new_path: Option<String>,
    renamed: bool,
    added: bool,
    deleted: bool,
    in_hunk: bool,
    additions: i32,
    deletions: i32,
}

impl DiffBlock {
    fn new(header: &str) -> Self {
        let (header_old, header_new) = parse_diff_header_paths(header);
        DiffBlock {
            header_old,
            header_new,
            old_path: None,
            new_path: None,
            renamed: false,
            added: false,
            deleted: false,
            in_hunk: false,
            additions: 0,
            deletions: 0,
        }
    }

    fn finish(self) -> GraphFileChange {
        let new_path = self.new_path.or(self.header_new);
        let old_path = self.old_path.or(self.header_old);
        let (status, path, previous_path) = if self.renamed {
            (
                "renamed",
                new_path.or_else(|| old_path.clone()).unwrap_or_default(),
                old_path,
            )
        } else if self.added {
            ("added", new_path.or(old_path).unwrap_or_default(), None)
        } else if self.deleted {
            ("deleted", old_path.or(new_path).unwrap_or_default(), None)
        } else {
            ("modified", new_path.or(old_path).unwrap_or_default(), None)
        };
        GraphFileChange {
            path,
            previous_path,
            status: status.to_string(),
            additions: self.additions,
            deletions: self.deletions,
        }
    }
}

/// Split a `diff --git a/X b/Y` header tail into (old, new) paths with the
/// `a/`/`b/` prefixes stripped. Whitespace-split is unambiguous for the common
/// no-space case; quoted/spaced paths fall back on the more reliable
/// `---`/`+++`/`rename` lines, so this is only a backstop for hunkless entries
/// (binary or pure mode changes).
fn parse_diff_header_paths(header: &str) -> (Option<String>, Option<String>) {
    let tokens: Vec<&str> = header.split_whitespace().collect();
    if tokens.len() == 2 {
        (
            Some(strip_diff_prefix(tokens[0])),
            Some(strip_diff_prefix(tokens[1])),
        )
    } else {
        (None, None)
    }
}

/// Strip a leading `a/`/`b/` diff prefix, then any surrounding quotes git adds
/// for paths with special characters.
fn strip_diff_prefix(path: &str) -> String {
    let path = path
        .strip_prefix("a/")
        .or_else(|| path.strip_prefix("b/"))
        .unwrap_or(path);
    unquote_diff_path(path)
}

/// Drop surrounding double quotes git adds around a path with special
/// characters. C-escapes inside are left as-is (rare; the path still renders
/// recognizably).
fn unquote_diff_path(path: &str) -> String {
    let trimmed = path.trim();
    trimmed
        .strip_prefix('"')
        .and_then(|p| p.strip_suffix('"'))
        .unwrap_or(trimmed)
        .to_string()
}
