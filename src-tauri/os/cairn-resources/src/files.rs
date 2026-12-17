//! File-change resource readers and projections.

use std::sync::Arc;

use super::common::{parse_optional_usize_param, read_resource, resolve_issue_id};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core_base::diff::NodeDiff;

use cairn_common::query::QueryParam;
use cairn_core_base::storage::{LocalDb, NodeDiffFile, RowExt};

// ============================================================================
// File Changes Readers
// ============================================================================

#[derive(Clone)]
struct FileProjectionEntry {
    path: String,
    display: String,
}

fn parse_file_projection_lines(
    params: &[QueryParam],
    entries: Vec<FileProjectionEntry>,
    resource_name: &str,
) -> Result<String, String> {
    // `glob` is this resource's own pushdown filter; `grep` is now a universal
    // view projection applied upstream over this rendered body (the
    // glob-filtered file list), so grep-family params are stripped before this
    // renderer runs and are not accepted here. A projection with only modifiers
    // (output_mode, offset/limit) lists every changed entry in the chosen mode;
    // `output_mode=files_with_matches` (the default) is the common case and must
    // never error. `resource_name` still labels the empty-match note.
    let glob = find_query_value(params, "glob");

    if let Some(unsupported) = params.iter().find(|param| {
        !["glob", "output_mode", "offset", "limit", "head_limit"].contains(&param.key.as_str())
    }) {
        return Err(format!(
            "Unsupported query parameter '{}' for {} projection",
            unsupported.key, resource_name
        ));
    }

    let offset = parse_optional_usize_param(params, "offset")?.unwrap_or(0);
    let limit = parse_optional_usize_param(params, "head_limit")?
        .or(parse_optional_usize_param(params, "limit")?)
        .unwrap_or(usize::MAX);
    let output_mode = find_query_value(params, "output_mode").unwrap_or("files_with_matches");
    if !matches!(output_mode, "files_with_matches" | "content" | "count") {
        return Err(format!(
            "Invalid output_mode '{}'. Must be 'content', 'files_with_matches', or 'count'.",
            output_mode
        ));
    }

    let glob_matcher = match glob {
        Some(pattern) => Some(
            globset::GlobBuilder::new(pattern)
                .literal_separator(false)
                .build()
                .map_err(|error| format!("Invalid glob '{}': {}", pattern, error))?
                .compile_matcher(),
        ),
        None => None,
    };

    let filtered = entries
        .into_iter()
        .filter(|entry| {
            glob_matcher
                .as_ref()
                .map(|matcher| matcher.is_match(&entry.path))
                .unwrap_or(true)
        })
        .map(|entry| entry.display)
        .collect::<Vec<_>>();

    if filtered.is_empty() {
        return Ok(format!(
            "No file changes matched {} projection.",
            resource_name
        ));
    }

    let sliced = filtered
        .into_iter()
        .skip(offset)
        .take(limit)
        .collect::<Vec<_>>();
    Ok(match output_mode {
        "count" => sliced
            .into_iter()
            .map(|line| format!("{}:1", line))
            .collect::<Vec<_>>()
            .join("\n"),
        _ => sliced.join("\n"),
    })
}

pub(super) type FileChangeRow = (String, String, Option<i32>, Option<i32>, Option<String>);

fn merge_optional_counts(existing: Option<i32>, next: Option<i32>) -> Option<i32> {
    match (existing, next) {
        (Some(existing), Some(next)) => Some(existing + next),
        (Some(existing), None) => Some(existing),
        (None, Some(next)) => Some(next),
        (None, None) => None,
    }
}

pub(super) fn dedupe_file_changes_by_path(rows: &[FileChangeRow]) -> Vec<FileChangeRow> {
    let mut deduped: Vec<FileChangeRow> = Vec::new();

    for (file_path, status, additions, deletions, previous_path) in rows {
        if let Some((
            _,
            existing_status,
            existing_additions,
            existing_deletions,
            existing_previous_path,
        )) = deduped
            .iter_mut()
            .find(|(existing_path, _, _, _, _)| existing_path == file_path)
        {
            *existing_status = status.clone();
            *existing_additions = merge_optional_counts(*existing_additions, *additions);
            *existing_deletions = merge_optional_counts(*existing_deletions, *deletions);
            if previous_path.is_some() {
                *existing_previous_path = previous_path.clone();
            }
            continue;
        }

        deduped.push((
            file_path.clone(),
            status.clone(),
            *additions,
            *deletions,
            previous_path.clone(),
        ));
    }

    deduped
}

pub(super) fn push_file_change_table(output: &mut String, rows: &[FileChangeRow]) {
    push_file_change_table_with(output, rows, &|_| None);
}

/// [`push_file_change_table`] with `cell` overriding a path's `+/-` cell, as a
/// binary change's marker replaces its meaningless 0/0.
pub(super) fn push_file_change_table_with(
    output: &mut String,
    rows: &[FileChangeRow],
    cell: &dyn Fn(&str) -> Option<String>,
) {
    output.push_str("| File | Status | +/- |\n");
    output.push_str("|------|--------|-----|\n");

    for (file_path, status, additions, deletions, previous_path) in
        dedupe_file_changes_by_path(rows)
    {
        let changes = cell(&file_path).unwrap_or_else(|| match (additions, deletions) {
            (Some(a), Some(d)) => format!("+{} -{}", a, d),
            _ => "-".to_string(),
        });

        let file_display = if let Some(prev) = previous_path {
            format!("{} → {}", prev, file_path)
        } else {
            file_path
        };

        output.push_str(&format!(
            "| {} | {} | {} |\n",
            file_display, status, changes
        ));
    }
}

// ============================================================================
// Issue `/changed`: the issue's net change at its change node
// ============================================================================

/// The top-level node whose branch carries an issue's change. Its
/// `node_base_tip_diff` is what `/changed` renders, so `/changed`, the node's
/// `/diff` and the PR artifact's file list are one set of rows.
#[derive(Debug, Clone, PartialEq, Eq)]
struct ChangeNode {
    job_id: String,
    exec_seq: i64,
    segment: String,
    branch: Option<String>,
}

impl ChangeNode {
    fn uri(&self, project_key: &str, number: i32) -> String {
        format!(
            "cairn://p/{project_key}/{number}/{}/{}",
            self.exec_seq, self.segment
        )
    }

    /// ` on branch `B``, or nothing when the node no longer records one.
    fn branch_clause(&self) -> String {
        self.branch
            .as_deref()
            .map(|branch| format!(" on branch `{branch}`"))
            .unwrap_or_default()
    }
}

enum IssueChange {
    /// No top-level node of the issue has a branch. Holds its execution seqs.
    NoChangeNode { executions: Vec<i64> },
    /// The change node is known but its range did not resolve.
    Unresolved { node: ChangeNode, reason: String },
    Resolved {
        node: ChangeNode,
        diff: Arc<NodeDiff>,
    },
}

/// The first row of a `(job id, execution seq, uri segment, branch)` query as a
/// [`ChangeNode`].
async fn query_change_node(
    conn: &cairn_db::storage::TrackedConnection,
    sql: &str,
    issue_id: &str,
) -> Result<Option<ChangeNode>, String> {
    fn fail(error: impl std::fmt::Display) -> String {
        format!("Failed to load the issue's change node: {error}")
    }
    let mut rows = conn.query(sql, (issue_id,)).await.map_err(fail)?;
    let Some(row) = rows.next().await.map_err(fail)? else {
        return Ok(None);
    };
    let (Ok(job_id), Ok(Some(exec_seq)), Ok(segment), Ok(branch)) =
        (row.text(0), row.opt_i64(1), row.text(2), row.opt_text(3))
    else {
        return Ok(None);
    };
    Ok(Some(ChangeNode {
        job_id,
        exec_seq,
        segment,
        branch: branch.filter(|branch| !branch.is_empty()),
    }))
}

/// The issue's change node and its execution seqs.
///
/// The change node is the job presenting the issue's most recent merge request
/// (for a legacy row owned by a `pr` action run, the run's parent job, as the
/// `create-pr` artifact resolves it), whether or not its branch is still
/// recorded: an archived range resolves through its execution. With no merge
/// request it is the most recent top-level node with a branch.
async fn load_change_node_rows(
    conn: &cairn_db::storage::TrackedConnection,
    issue_id: &str,
) -> Result<(Option<ChangeNode>, Vec<i64>), String> {
    let presenting = query_change_node(
        conn,
        "SELECT j.id, e.seq, j.uri_segment, j.branch
         FROM merge_requests mr
         LEFT JOIN action_runs ar ON ar.id = mr.job_id
         JOIN jobs j ON j.id = COALESCE(ar.parent_job_id, mr.job_id)
         JOIN executions e ON j.execution_id = e.id
         WHERE mr.issue_id = ?1
           AND j.parent_job_id IS NULL
           AND j.uri_segment IS NOT NULL AND j.uri_segment <> ''
         ORDER BY mr.opened_at DESC, mr.updated_at DESC
         LIMIT 1",
        issue_id,
    )
    .await?;
    let node = match presenting {
        Some(node) => Some(node),
        None => {
            query_change_node(
                conn,
                "SELECT j.id, e.seq, j.uri_segment, j.branch
                 FROM jobs j JOIN executions e ON j.execution_id = e.id
                 WHERE j.issue_id = ?1
                   AND j.parent_job_id IS NULL
                   AND j.branch IS NOT NULL AND j.branch <> ''
                   AND j.uri_segment IS NOT NULL AND j.uri_segment <> ''
                 ORDER BY j.created_at DESC, e.seq DESC
                 LIMIT 1",
                issue_id,
            )
            .await?
        }
    };

    fn fail(error: impl std::fmt::Display) -> String {
        format!("Failed to load the issue's executions: {error}")
    }
    let mut executions = Vec::new();
    let mut rows = conn
        .query(
            "SELECT seq FROM executions WHERE issue_id = ?1 AND seq IS NOT NULL ORDER BY seq",
            (issue_id,),
        )
        .await
        .map_err(fail)?;
    while let Some(row) = rows.next().await.map_err(fail)? {
        if let Ok(Some(seq)) = row.opt_i64(0) {
            executions.push(seq);
        }
    }

    Ok((node, executions))
}

/// Resolve what the issue changed. The rows are read in one short read; the
/// diff itself is computed after it, with no transaction open.
async fn resolve_issue_change(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<IssueChange, String> {
    let key = project_key.to_owned();
    let (node, executions) = read_resource(db, move |conn| {
        Box::pin(async move {
            let (_, issue_id) = resolve_issue_id(conn, &key, number).await?;
            load_change_node_rows(conn, &issue_id).await
        })
    })
    .await?;

    let Some(node) = node else {
        return Ok(IssueChange::NoChangeNode { executions });
    };
    match cairn_core_base::diff::node_cached_diff(
        db,
        &node.job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
        false,
    )
    .await
    {
        Ok(Some(diff)) => Ok(IssueChange::Resolved { node, diff }),
        Ok(None) => Ok(IssueChange::Unresolved {
            node,
            reason: "neither the live branch store nor archived execution history supplies \
                     its base and head"
                .to_string(),
        }),
        Err(reason) => Ok(IssueChange::Unresolved { node, reason }),
    }
}

/// The sentence that stands in for the rows when there are none to show, or
/// `None` when the change resolved.
fn unresolved_note(project_key: &str, number: i32, change: &IssueChange) -> Option<String> {
    match change {
        IssueChange::Resolved { .. } => None,
        IssueChange::NoChangeNode { executions } if executions.is_empty() => Some(format!(
            "Issue {project_key}/{number} has no executions, so it has no change to show."
        )),
        IssueChange::NoChangeNode { executions } => Some(format!(
            "No node of issue {project_key}/{number} has a branch, so it has no change to show. \
             Its executions: {}.",
            executions
                .iter()
                .map(|seq| format!("`cairn://p/{project_key}/{number}/executions/{seq}`"))
                .collect::<Vec<_>>()
                .join(", ")
        )),
        IssueChange::Unresolved { node, reason } => {
            let uri = node.uri(project_key, number);
            Some(format!(
                "The issue's change is `{uri}`{}, and its range did not resolve: {reason}. \
                 `{uri}/diff` shows what can still be recovered.",
                node.branch_clause()
            ))
        }
    }
}

fn short_sha(sha: &str) -> &str {
    sha.get(..12).unwrap_or(sha)
}

fn format_size(bytes: u64) -> String {
    const KIB: u64 = 1024;
    if bytes >= KIB * KIB {
        format!("{:.1} MiB", bytes as f64 / (KIB * KIB) as f64)
    } else if bytes >= KIB {
        format!("{:.1} KiB", bytes as f64 / KIB as f64)
    } else {
        format!("{bytes} B")
    }
}

fn file_display(file: &NodeDiffFile) -> String {
    match &file.previous_path {
        Some(previous) => format!("{previous} → {}", file.path),
        None => file.path.clone(),
    }
}

fn change_cell(file: &NodeDiffFile) -> String {
    if !file.binary {
        return format!("+{} -{}", file.additions, file.deletions);
    }
    binary_change_cell(file.old_size, file.new_size)
}

/// The `+/-` cell of a binary change: the marker and its blob sizes.
pub(super) fn binary_change_cell(old_size: Option<u64>, new_size: Option<u64>) -> String {
    match (old_size, new_size) {
        (Some(old), Some(new)) => {
            format!("binary, {} → {}", format_size(old), format_size(new))
        }
        (Some(size), None) | (None, Some(size)) => format!("binary, {}", format_size(size)),
        (None, None) => "binary".to_string(),
    }
}

fn render_issue_change(project_key: &str, number: i32, change: &IssueChange) -> String {
    let mut out = format!("# Files Changed - {project_key}/{number}\n\n");
    let IssueChange::Resolved { node, diff } = change else {
        if let Some(note) = unresolved_note(project_key, number, change) {
            out.push_str(&note);
            out.push('\n');
        }
        return out;
    };

    let uri = node.uri(project_key, number);
    out.push_str(&format!(
        "The issue's net change at `{uri}`{}: head `{}` against base `{}` on `{}`. \
         These are the rows of `{uri}/diff`.\n\n",
        node.branch_clause(),
        short_sha(&diff.tip_sha),
        short_sha(&diff.base_sha),
        diff.integration_target,
    ));
    out.push_str(&format!(
        "**{} files, +{} -{}**\n\n",
        diff.files.len(),
        diff.total_additions,
        diff.total_deletions
    ));
    if diff.files.is_empty() {
        out.push_str("No changes in the node range.\n");
        return out;
    }
    out.push_str("| File | Status | +/- |\n|------|--------|-----|\n");
    for file in &diff.files {
        out.push_str(&format!(
            "| {} | {} | {} |\n",
            file_display(file),
            file.status,
            change_cell(file)
        ));
    }
    out.push_str(&format!(
        "\nUse `{uri}/diff?view=patch&file=PATH` for one file's patch.\n"
    ));
    out
}

/// The issue's net change: the change node's rows, the same rows as its `/diff`.
pub(super) async fn read_issue_changed(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
) -> Result<String, String> {
    let change = resolve_issue_change(orch, db, project_key, number).await?;
    Ok(render_issue_change(project_key, number, &change))
}

/// The `glob`/`output_mode`/`limit` projection over the same rows as
/// [`read_issue_changed`].
pub(super) async fn read_issue_changed_projection(
    orch: &Orchestrator,
    db: &LocalDb,
    project_key: &str,
    number: i32,
    params: &[QueryParam],
) -> Result<String, String> {
    let change = resolve_issue_change(orch, db, project_key, number).await?;
    let IssueChange::Resolved { diff, .. } = &change else {
        return Ok(unresolved_note(project_key, number, &change).unwrap_or_default());
    };
    let entries = diff
        .files
        .iter()
        .map(|file| FileProjectionEntry {
            path: file.path.clone(),
            display: file_display(file),
        })
        .collect();
    parse_file_projection_lines(params, entries, "issue files")
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_common::query::parse_query_params;

    fn node(job_id: &str, branch: &str) -> ChangeNode {
        ChangeNode {
            job_id: job_id.to_string(),
            exec_seq: 1,
            segment: job_id.to_string(),
            branch: Some(branch.to_string()),
        }
    }

    fn diff_file(path: &str, additions: u32, deletions: u32) -> NodeDiffFile {
        NodeDiffFile {
            path: path.to_string(),
            previous_path: None,
            status: "modified".to_string(),
            additions,
            deletions,
            patch: String::new(),
            binary: false,
            old_size: None,
            new_size: None,
        }
    }

    #[test]
    fn resolved_change_names_its_node_range_and_marks_binary_rows() {
        let mut renamed = diff_file("src/new.rs", 2, 1);
        renamed.previous_path = Some("src/old.rs".to_string());
        renamed.status = "renamed".to_string();
        let mut wasm = diff_file("pkg/a.wasm", 0, 0);
        wasm.binary = true;
        wasm.old_size = Some(42_188);
        wasm.new_size = Some(42_496);
        let change = IssueChange::Resolved {
            node: ChangeNode {
                job_id: "job".to_string(),
                exec_seq: 1,
                segment: "builder".to_string(),
                branch: Some("agent/b".to_string()),
            },
            diff: Arc::new(NodeDiff {
                files: vec![wasm, renamed, diff_file("z.md", 3, 0)],
                commits_ahead: 2,
                total_additions: 5,
                total_deletions: 1,
                base_sha: "7de129ae7179aaaaaaaa".to_string(),
                tip_sha: "57248c0fee4fbbbbbbbb".to_string(),
                integration_target: "main".to_string(),
            }),
        };

        let out = render_issue_change("cairn", 9020, &change);
        assert!(
            out.contains(
                "The issue's net change at `cairn://p/cairn/9020/1/builder` on branch `agent/b`: \
                 head `57248c0fee4f` against base `7de129ae7179` on `main`. These are the rows \
                 of `cairn://p/cairn/9020/1/builder/diff`."
            ),
            "{out}"
        );
        assert!(out.contains("**3 files, +5 -1**"), "{out}");
        assert!(
            out.contains("| pkg/a.wasm | modified | binary, 41.2 KiB → 41.5 KiB |"),
            "{out}"
        );
        assert!(
            out.contains("| src/old.rs → src/new.rs | renamed | +2 -1 |"),
            "{out}"
        );
        assert!(out.contains("| z.md | modified | +3 -0 |"), "{out}");
    }

    #[test]
    fn a_change_without_rows_says_why() {
        let none = IssueChange::NoChangeNode {
            executions: vec![1, 2],
        };
        let out = render_issue_change("cairn", 7, &none);
        assert!(
            out.contains("No node of issue cairn/7 has a branch"),
            "{out}"
        );
        assert!(out.contains("`cairn://p/cairn/7/executions/2`"), "{out}");

        let unresolved = IssueChange::Unresolved {
            node: node("builder", "agent/b"),
            reason: "no branch store".to_string(),
        };
        let out = render_issue_change("cairn", 7, &unresolved);
        assert!(
            out.contains(
                "`cairn://p/cairn/7/1/builder` on branch `agent/b`, and its range did not \
                 resolve: no branch store. `cairn://p/cairn/7/1/builder/diff`"
            ),
            "{out}"
        );
    }

    fn entries() -> Vec<FileProjectionEntry> {
        ["src/a.rs", "src/b.mjs", "README.md"]
            .into_iter()
            .map(|p| FileProjectionEntry {
                path: p.to_string(),
                display: p.to_string(),
            })
            .collect()
    }

    fn project(query: &str) -> Result<String, String> {
        let params = parse_query_params(query).unwrap();
        parse_file_projection_lines(&params, entries(), "node files")
    }

    #[test]
    fn output_mode_only_lists_all_entries() {
        // Modifier-only projection (no grep/glob): the default mode must list
        // every entry rather than erroring on a missing filter.
        let out = project("output_mode=files_with_matches").unwrap();
        assert!(out.contains("src/a.rs"), "{out}");
        assert!(out.contains("src/b.mjs"), "{out}");
        assert!(out.contains("README.md"), "{out}");
    }

    #[test]
    fn offset_limit_only_slices_all_entries() {
        let out = project("limit=1").unwrap();
        assert_eq!(out, "src/a.rs");
    }

    #[test]
    fn glob_filter_still_applies() {
        let out = project("glob=**/*.mjs").unwrap();
        assert_eq!(out, "src/b.mjs");
    }

    #[test]
    fn grep_is_not_accepted_by_the_projection() {
        // grep is now a universal view projection applied upstream over the
        // glob-filtered rendered body, so the projection itself rejects a
        // leftover grep param rather than filtering on it.
        project("grep=readme").unwrap_err();
    }
}
