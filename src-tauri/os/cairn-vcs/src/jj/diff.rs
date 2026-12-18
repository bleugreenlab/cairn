use super::*;
use std::path::Path;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GraphFileChange {
    pub path: String,
    pub previous_path: Option<String>,
    pub status: String,
    pub additions: i32,
    pub deletions: i32,
}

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

// WHY: a tree diff from the fork point, never a `base..head` revset diff: jj refuses to diff a
// revset with gaps, which a branch that merged its base in has.
pub fn logical_changed_files(
    jj: &JjEnv,
    repository: &Path,
    base: &str,
    head: &str,
) -> Result<Vec<GraphFileChange>, String> {
    logical_range_patch(jj, repository, base, head).map(|patch| parse_git_diff(&patch))
}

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
                let p = p.strip_suffix('\t').unwrap_or(p);
                if p == "/dev/null" {
                    *deleted = true;
                } else {
                    *path = Some(strip_diff_prefix(p));
                }
            } else if let Some(p) = line.strip_prefix("rename to ") {
                *path = Some(decode_diff_path(p));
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
        if let Some(p) = line.strip_prefix("rename from ") {
            b.renamed = true;
            b.old_path = Some(decode_diff_path(p));
        } else if let Some(p) = line.strip_prefix("rename to ") {
            b.renamed = true;
            b.new_path = Some(decode_diff_path(p));
        } else if line.starts_with("new file mode") {
            b.added = true;
        } else if line.starts_with("deleted file mode") {
            b.deleted = true;
        } else if let Some(p) = line.strip_prefix("--- ") {
            let p = p.strip_suffix('\t').unwrap_or(p);
            if p == "/dev/null" {
                b.added = true;
            } else {
                b.old_path = Some(strip_diff_prefix(p));
            }
        } else if let Some(p) = line.strip_prefix("+++ ") {
            let p = p.strip_suffix('\t').unwrap_or(p);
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

pub fn parse_git_patch(diff: &str) -> Vec<GraphFileChange> {
    parse_git_diff(diff)
}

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

fn parse_diff_header_paths(header: &str) -> (Option<String>, Option<String>) {
    if let Some(path) = same_path_header(header) {
        return (Some(path.clone()), Some(path));
    }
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

fn same_path_header(header: &str) -> Option<String> {
    let mid = header.len() / 2;
    if header.len().is_multiple_of(2)
        || !header.is_char_boundary(mid)
        || header.as_bytes()[mid] != b' '
    {
        return None;
    }
    let side = |half: &str| {
        let half = decode_diff_path(half);
        half.strip_prefix("a/")
            .or_else(|| half.strip_prefix("b/"))
            .map(str::to_string)
    };
    let old = side(&header[..mid])?;
    (side(&header[mid + 1..])? == old).then_some(old)
}

fn strip_diff_prefix(path: &str) -> String {
    let path = decode_diff_path(path);
    if let Some(stripped) = path.strip_prefix("a/").or_else(|| path.strip_prefix("b/")) {
        return stripped.to_string();
    }
    path
}

fn decode_diff_path(raw: &str) -> String {
    let Some(inner) = raw
        .strip_prefix('"')
        .and_then(|rest| rest.strip_suffix('"'))
    else {
        return raw.to_string();
    };
    let mut bytes = Vec::with_capacity(inner.len());
    let mut rest = inner.as_bytes();
    while let Some((&byte, tail)) = rest.split_first() {
        rest = tail;
        if byte != b'\\' {
            bytes.push(byte);
            continue;
        }
        let Some((&escape, tail)) = rest.split_first() else {
            bytes.push(b'\\');
            break;
        };
        rest = tail;
        bytes.push(match escape {
            b'a' => 0x07,
            b'b' => 0x08,
            b'f' => 0x0c,
            b'n' => b'\n',
            b'r' => b'\r',
            b't' => b'\t',
            b'v' => 0x0b,
            b'0'..=b'7' => {
                let digits = rest
                    .iter()
                    .take(2)
                    .take_while(|digit| (b'0'..=b'7').contains(*digit))
                    .count();
                let value = std::iter::once(escape)
                    .chain(rest[..digits].iter().copied())
                    .fold(0u32, |acc, digit| acc * 8 + u32::from(digit - b'0'));
                rest = &rest[digits..];
                value as u8
            }
            other => other,
        });
    }
    String::from_utf8_lossy(&bytes).into_owned()
}
