//! Layered node workspace diff resource.

use std::collections::HashMap;
use std::path::Path;
#[cfg(test)]
use std::path::{Component, PathBuf};

use cairn_common::query::QueryParam;
use globset::GlobBuilder;

use super::common::{find_node_job, read_resource};
use super::files::{
    binary_change_cell, dedupe_file_changes_by_path, push_file_change_table_with, FileChangeRow,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::query::find_query_value;
use cairn_core_base::diff::ResolvedNodeRange;
use cairn_core_base::storage::{
    count_commits_ahead, list_range_commits, render_range_patch, ObjectStore, RangePatch, RowExt,
};

use cairn_core::internal::resource_support::paging::ReadLimits;

const FINDING_CAP: usize = 100;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiffView {
    Summary,
    Commits,
    Patch,
    Symbols,
    Check,
}

#[derive(Debug)]
struct DiffRequest<'a> {
    view: DiffView,
    file: Option<&'a str>,
    glob: Option<&'a str>,
}

/// The names a node's diff is labelled with when no range resolves for it.
#[derive(Debug)]
struct DiffCoords {
    /// The branch this node's work merges into, as recorded by `base_branch`:
    /// the parent issue's branch for a stacked child, the project default
    /// otherwise.
    base_branch: String,
    branch: Option<String>,
}

#[derive(Debug)]
struct DisplayCommit {
    commit_id: String,
    change_id: Option<String>,
    description: String,
    author: String,
    timestamp: String,
    working_copy: bool,
}

#[derive(Debug, Default)]
struct CheckData {
    workspace_state: String,
    dirty_paths: Vec<String>,
    conflicted_files: Vec<String>,
    conflicted_commits: Vec<cairn_core_base::jj::ConflictedCommit>,
    marker_findings: Vec<LineFinding>,
    marker_total: usize,
    whitespace_findings: Vec<LineFinding>,
    whitespace_total: usize,
}

/// Where the symbols view reads a changed file's current content: the resolved
/// range's own store at its tip, so outlines describe the same commit the
/// summary and patch do.
enum DiffContentSource {
    #[cfg(test)]
    Live {
        worktree: PathBuf,
    },
    Store {
        store: Box<ObjectStore>,
        tip_sha: String,
    },
    Unavailable {
        reason: String,
    },
}

impl DiffContentSource {
    fn read_path(&self, path: &str) -> Result<Vec<u8>, String> {
        match self {
            #[cfg(test)]
            Self::Live { worktree } => {
                let relative = Path::new(path);
                if relative.as_os_str().is_empty()
                    || relative.is_absolute()
                    || !relative
                        .components()
                        .all(|component| matches!(component, Component::Normal(_)))
                {
                    return Err("invalid non-relative changed path".to_string());
                }
                read_live_source_no_follow(worktree, relative)
            }
            Self::Store { store, tip_sha } => store
                .resolve_path_at_commit(tip_sha, path)
                .map_err(|error| format!("source at the range tip could not be resolved: {error}")),
            Self::Unavailable { reason } => Err(reason.clone()),
        }
    }
}

#[cfg(all(test, unix))]
fn read_live_source_no_follow(worktree: &Path, relative: &Path) -> Result<Vec<u8>, String> {
    use std::ffi::CString;
    use std::fs::File;
    use std::io::Read;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::os::unix::ffi::OsStrExt;

    fn owned_fd(fd: libc::c_int, context: &str) -> Result<OwnedFd, String> {
        if fd < 0 {
            let error = std::io::Error::last_os_error();
            if error.raw_os_error() == Some(libc::ELOOP) {
                return Err("live source is a symlink and is not analyzed".to_string());
            }
            return Err(format!("live source could not open {context}: {error}"));
        }
        // SAFETY: `fd` is a newly opened descriptor and ownership transfers to
        // the returned `OwnedFd`, which closes it exactly once.
        Ok(unsafe { OwnedFd::from_raw_fd(fd) })
    }

    let root = CString::new(worktree.as_os_str().as_bytes())
        .map_err(|_| "live worktree path contains a NUL byte".to_string())?;
    // SAFETY: `root` is a valid NUL-terminated path. The returned descriptor is
    // immediately wrapped in `OwnedFd`; `O_NOFOLLOW` rejects a symlink root.
    let root_fd = unsafe {
        libc::open(
            root.as_ptr(),
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW,
        )
    };
    let mut directory = owned_fd(root_fd, "worktree directory")?;
    let components = relative
        .components()
        .map(|component| match component {
            Component::Normal(name) => CString::new(name.as_bytes())
                .map_err(|_| "live source path contains a NUL byte".to_string()),
            _ => Err("invalid non-relative changed path".to_string()),
        })
        .collect::<Result<Vec<_>, _>>()?;

    for (index, component) in components.iter().enumerate() {
        let final_component = index + 1 == components.len();
        let flags = if final_component {
            libc::O_RDONLY | libc::O_CLOEXEC | libc::O_NOFOLLOW | libc::O_NONBLOCK
        } else {
            libc::O_RDONLY | libc::O_DIRECTORY | libc::O_CLOEXEC | libc::O_NOFOLLOW
        };
        // SAFETY: `directory` remains open for this call, `component` is a valid
        // NUL-terminated single path component, and the result is immediately
        // transferred to `OwnedFd`. Traversal never re-resolves an inspected path.
        let fd = unsafe { libc::openat(directory.as_raw_fd(), component.as_ptr(), flags) };
        let opened = owned_fd(fd, "changed path component")?;
        if final_component {
            let mut file = File::from(opened);
            let metadata = file
                .metadata()
                .map_err(|error| format!("live source metadata is unavailable: {error}"))?;
            if !metadata.is_file() {
                return Err("live source is not a regular file".to_string());
            }
            let mut bytes = Vec::new();
            file.read_to_end(&mut bytes)
                .map_err(|error| format!("live source could not be read: {error}"))?;
            return Ok(bytes);
        }
        directory = opened;
    }

    Err("invalid empty changed path".to_string())
}

#[cfg(all(test, not(unix)))]
fn read_live_source_no_follow(_worktree: &Path, _relative: &Path) -> Result<Vec<u8>, String> {
    Err("atomic no-follow live source reads are unavailable on this platform".to_string())
}

struct DiffData {
    source_note: Option<String>,
    content_source: DiffContentSource,
    base_branch: String,
    /// The commit this diff is rendered against: the live fork point of the
    /// branch and its integration target, or an archived range's recorded base.
    fork_point: Option<String>,
    /// The base branch's head now, for a live range. Rendered beside the fork
    /// point because the two differ whenever the base has advanced past the
    /// branch, and a page naming only one reads as the other.
    base_head: Option<String>,
    current_revision: Option<String>,
    branch: Option<String>,
    commits_ahead: Option<i32>,
    rows: Vec<FileChangeRow>,
    binary: BinarySizes,
    /// `None` when no range resolved: every view then says the diff is
    /// unavailable rather than rendering an empty change set.
    patch: Option<String>,
    commits: Option<Vec<DisplayCommit>>,
    check: CheckData,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct LineFinding {
    path: String,
    line: usize,
    detail: String,
}

pub(super) async fn read_node_diff(
    orch: &Orchestrator,
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    params: &[QueryParam],
    limits: ReadLimits,
) -> Result<String, String> {
    let request = match parse_diff_request(params) {
        Ok(request) => request,
        Err(error) => return Err(error),
    };
    let db = orch.db.for_project(project).await;
    let (project_key, node) = (project.to_owned(), node_id.to_owned());
    let (job_id, coords) = match read_resource(&db, move |conn| {
        Box::pin(async move {
            let job = find_node_job(conn, &project_key, number, exec_seq, &node).await?;
            let coords = load_diff_coords(conn, &job.id).await?;
            Ok((job.id, coords))
        })
    })
    .await
    {
        Ok(found) => found,
        Err(error) => return Err(error),
    };

    // The one range every rendering of "what this node changed" resolves, live
    // or archived; summary, patch, commits, check, and symbols all read it.
    let resolved = cairn_core_base::diff::resolve_node_range(
        &db,
        &job_id,
        &orch.jj_binary_path,
        &orch.config_dir,
    )
    .await;
    let mut data = match resolved {
        Ok(Some(range)) => match range_data(range, limits) {
            Ok(data) => data,
            Err(error) => {
                unavailable_data(coords, format!("its patch could not be rendered: {error}"))
            }
        },
        Ok(None) => unavailable_data(
            coords,
            "this node has neither a live branch range nor archived execution history".to_string(),
        ),
        Err(error) => unavailable_data(coords, format!("its range could not be resolved: {error}")),
    };

    if let Some(pattern) = request.glob {
        let matcher = match GlobBuilder::new(pattern).literal_separator(false).build() {
            Ok(glob) => glob.compile_matcher(),
            Err(error) => return Err(format!("Invalid glob '{pattern}': {error}")),
        };
        filter_diff_data_by_glob(&mut data, &matcher);
    }

    Ok(match request.view {
        DiffView::Summary => render_summary(project, number, exec_seq, node_id, &data),
        DiffView::Commits => render_commits(project, number, node_id, &data),
        DiffView::Patch => {
            let patch = data.patch.as_deref().unwrap_or_default();
            let scoped = if let Some(path) = request.file {
                filter_patch(patch, Some(path), None)
            } else {
                patch.to_string()
            };
            render_patch(
                project,
                number,
                node_id,
                &data,
                &scoped,
                request.file,
                request.glob,
            )
        }
        DiffView::Symbols => render_symbols(project, number, node_id, &data, request.glob),
        DiffView::Check => render_check(project, number, node_id, &data),
    })
}

fn parse_diff_request(params: &[QueryParam]) -> Result<DiffRequest<'_>, String> {
    if let Some(param) = params
        .iter()
        .find(|param| !matches!(param.key.as_str(), "view" | "file" | "glob"))
    {
        return Err(format!(
            "Unsupported query parameter '{}' for node diff",
            param.key
        ));
    }
    let file = find_query_value(params, "file").filter(|value| !value.is_empty());
    let glob = find_query_value(params, "glob").filter(|value| !value.is_empty());
    if file.is_some() && glob.is_some() {
        return Err("node diff accepts either file=PATH or glob=PATTERN, not both".to_string());
    }
    let view = match find_query_value(params, "view") {
        None if file.is_some() => DiffView::Patch,
        None => DiffView::Summary,
        Some("commits") => DiffView::Commits,
        Some("patch") => DiffView::Patch,
        Some("symbols") => DiffView::Symbols,
        Some("check") => DiffView::Check,
        Some(value) => {
            return Err(format!(
                "Invalid node diff view '{value}'. Expected commits, patch, symbols, or check."
            ));
        }
    };
    if file.is_some() && view != DiffView::Patch {
        return Err("file=PATH is only valid with view=patch".to_string());
    }
    if glob.is_some() && matches!(view, DiffView::Commits | DiffView::Check) {
        return Err(
            "glob=PATTERN is only valid with the summary, patch, or symbols view".to_string(),
        );
    }
    Ok(DiffRequest { view, file, glob })
}

async fn load_diff_coords(
    conn: &cairn_db::storage::TrackedConnection,
    job_id: &str,
) -> Result<DiffCoords, String> {
    let mut rows = conn
        .query(
            "SELECT COALESCE(j.base_branch, p.default_branch, 'main'), j.branch
             FROM jobs j JOIN projects p ON j.project_id = p.id
             WHERE j.id = ?1 LIMIT 1",
            (job_id,),
        )
        .await
        .map_err(|error| format!("Failed to load node diff coordinates: {error}"))?;
    let row = rows
        .next()
        .await
        .map_err(|error| format!("Failed to load node diff coordinates: {error}"))?
        .ok_or_else(|| "Node diff coordinates were not found".to_string())?;
    let branch = row
        .opt_text(1)
        .ok()
        .flatten()
        .filter(|value| !value.is_empty());
    Ok(DiffCoords {
        base_branch: row
            .text(0)
            .map_err(|error| format!("Invalid node diff base branch: {error}"))?,
        branch,
    })
}

/// The content of `base..tip` read from the object store: the unified patch and
/// one row per changed path. The single diff computation node `/diff` and
/// `cairn://p/{project}/vcs/diff` share, so the two cannot render one range two
/// ways.
pub(super) struct RangeDiff {
    pub patch: String,
    pub rows: Vec<FileChangeRow>,
    /// The binary changes among `rows`, keyed by path.
    pub binary: BinarySizes,
}

/// A binary change's old and new blob sizes, keyed by path.
pub(super) type BinarySizes = HashMap<String, (Option<u64>, Option<u64>)>;

/// The patch and per-file rows of `base..tip`, for the paths `include` accepts.
pub(super) fn diff_data_between(
    store: &ObjectStore,
    base: &str,
    tip: &str,
    include: &dyn Fn(&str) -> bool,
) -> Result<RangeDiff, String> {
    let RangePatch { patch, files } = render_range_patch(store, base, tip, include)?;
    let binary = files
        .iter()
        .filter(|file| file.binary)
        .map(|file| (file.path.clone(), (file.old_size, file.new_size)))
        .collect();
    let rows = files
        .into_iter()
        .map(|file| {
            (
                file.path,
                file.status,
                Some(file.additions as i32),
                Some(file.deletions as i32),
                None,
            )
        })
        .collect();
    Ok(RangeDiff {
        patch,
        rows,
        binary,
    })
}

/// Every view's data from the node's one resolved range.
fn range_data(range: ResolvedNodeRange, limits: ReadLimits) -> Result<DiffData, String> {
    let ResolvedNodeRange {
        store,
        base_sha,
        tip_sha,
        integration_target,
        branch,
        target_head,
    } = range;
    let RangeDiff {
        patch,
        rows,
        binary,
    } = diff_data_between(&store, &base_sha, &tip_sha, &|_| true)?;
    let commits = list_range_commits(&store, &base_sha, &tip_sha)
        .ok()
        .map(|commits| {
            commits
                .into_iter()
                .map(|commit| DisplayCommit {
                    commit_id: commit.sha,
                    change_id: None,
                    description: commit.summary,
                    author: commit.author,
                    timestamp: commit.timestamp.to_string(),
                    working_copy: false,
                })
                .collect::<Vec<_>>()
        });
    let (marker_findings, marker_total) = scan_added_lines(
        &patch,
        ScanKind::Marker,
        limits.limit(None, FINDING_CAP, None),
    );
    let (whitespace_findings, whitespace_total) = scan_added_lines(
        &patch,
        ScanKind::Whitespace,
        limits.limit(None, FINDING_CAP, None),
    );
    let commits_ahead = count_commits_ahead(&store, &base_sha, &tip_sha);
    let archived = target_head.is_none();
    Ok(DiffData {
        source_note: archived.then(|| {
            "Rendered from recorded change history: the branch has no live range of its own."
                .to_string()
        }),
        content_source: DiffContentSource::Store {
            store: Box::new(store),
            tip_sha: tip_sha.clone(),
        },
        base_branch: integration_target,
        fork_point: Some(base_sha),
        base_head: target_head,
        current_revision: Some(tip_sha),
        branch,
        commits_ahead: Some(commits_ahead),
        rows,
        binary,
        patch: Some(patch),
        commits,
        check: CheckData {
            workspace_state: if archived {
                "unavailable (archived range)"
            } else {
                "runner logical head"
            }
            .to_string(),
            marker_findings,
            marker_total,
            whitespace_findings,
            whitespace_total,
            ..CheckData::default()
        },
    })
}

/// A node with no resolvable range. Its changed files are not guessed from the
/// write log, whose paths need not match any `base..tip`; the page says the diff
/// is unavailable and why, labelled with the node's recorded branch names.
fn unavailable_data(coords: DiffCoords, reason: String) -> DiffData {
    DiffData {
        source_note: Some(format!("Diff unavailable: {reason}.")),
        content_source: DiffContentSource::Unavailable { reason },
        base_branch: coords.base_branch,
        fork_point: None,
        base_head: None,
        current_revision: None,
        branch: coords.branch,
        commits_ahead: None,
        rows: Vec::new(),
        binary: BinarySizes::new(),
        patch: None,
        commits: None,
        check: CheckData {
            workspace_state: "unavailable".to_string(),
            ..CheckData::default()
        },
    }
}

fn render_summary(
    project: &str,
    number: i32,
    exec_seq: i32,
    node_id: &str,
    data: &DiffData,
) -> String {
    let rows = dedupe_file_changes_by_path(&data.rows);
    let additions: i32 = rows.iter().filter_map(|row| row.2).sum();
    let deletions: i32 = rows.iter().filter_map(|row| row.3).sum();
    let conflict_state = if !data.check.conflicted_files.is_empty() {
        format!("jj conflict in {}", data.check.conflicted_files.join(", "))
    } else if !data.check.conflicted_commits.is_empty() {
        format!(
            "jj conflict in {} commit(s)",
            data.check.conflicted_commits.len()
        )
    } else {
        "none".to_string()
    };
    let mut out = format!("# Workspace Diff - {project}/{number} / {node_id}\n\n");
    out.push_str(&format!(
        "- Fork point with `{}`: `{}`",
        data.base_branch,
        short(data.fork_point.as_deref())
    ));
    if let Some(head) = data.base_head.as_deref() {
        out.push_str(&format!(
            " (`{}` tip: `{}`)",
            data.base_branch,
            short(Some(head))
        ));
    }
    out.push('\n');
    out.push_str(&format!(
        "- Current: `@- {}`",
        short(data.current_revision.as_deref())
    ));
    if let Some(branch) = &data.branch {
        out.push_str(&format!(" on bookmark `{branch}`"));
    }
    out.push('\n');
    out.push_str(&format!(
        "- Commits ahead: {}\n- Working copy: {}\n- Conflicts: {}\n",
        data.commits_ahead
            .map(|count| count.to_string())
            .unwrap_or_else(|| "unavailable".to_string()),
        data.check.workspace_state,
        conflict_state
    ));
    if let Some(note) = &data.source_note {
        out.push_str(&format!("\n> {note}\n"));
    }
    let diff_uri = format!("cairn://p/{project}/{number}/{exec_seq}/{node_id}/diff");
    if data.patch.is_none() {
        out.push_str("\nChanged files are unavailable.\n");
        return out;
    }
    out.push_str(&format!(
        "\n**{} files, +{} -{}**\n\n",
        rows.len(),
        additions,
        deletions
    ));
    if rows.is_empty() {
        out.push_str("No changes in the node range.\n");
    } else {
        push_file_change_table_with(&mut out, &rows, &|path| {
            data.binary
                .get(path)
                .map(|(old, new)| binary_change_cell(*old, *new))
        });
        out.push_str(&format!(
            "\nUse `{diff_uri}?view=patch&file=PATH` for one file.\n"
        ));
    }
    out.push_str(&format!(
        "\n## Drill down\n\n- `{diff_uri}?view=commits`\n- `{diff_uri}?view=patch`\n- `{diff_uri}?view=symbols`\n- `{diff_uri}?view=check`\n"
    ));
    out
}

fn render_commits(project: &str, number: i32, node_id: &str, data: &DiffData) -> String {
    let mut out = format!("# Commits - {project}/{number} / {node_id}\n\n");
    let Some(commits) = &data.commits else {
        out.push_str(
            data.source_note
                .as_deref()
                .unwrap_or("Commit history is unavailable."),
        );
        return out;
    };
    if let Some(note) = &data.source_note {
        out.push_str(&format!("> {note}\n\n"));
    }
    if commits.is_empty() {
        out.push_str("No non-empty commits in the node range.\n");
        return out;
    }
    out.push_str("| Commit | Change | Description | Author | Timestamp |\n|---|---|---|---|---|\n");
    for commit in commits {
        let commit_label = if commit.working_copy {
            format!("{} @ (working copy)", short(Some(&commit.commit_id)))
        } else {
            short(Some(&commit.commit_id)).to_string()
        };
        out.push_str(&format!(
            "| `{}` | {} | {} | {} | {} |\n",
            escape_table(&commit_label),
            commit
                .change_id
                .as_deref()
                .map(|id| format!("`{}`", escape_table(id)))
                .unwrap_or_else(|| "unavailable (archived Git object)".to_string()),
            escape_table(if commit.description.is_empty() {
                "(no description)"
            } else {
                &commit.description
            }),
            escape_table(&commit.author),
            escape_table(&commit.timestamp),
        ));
    }
    out
}

fn render_patch(
    project: &str,
    number: i32,
    node_id: &str,
    data: &DiffData,
    patch: &str,
    file: Option<&str>,
    glob: Option<&str>,
) -> String {
    let mut out = format!("# Patch - {project}/{number} / {node_id}");
    if let Some(file) = file {
        out.push_str(&format!(" / {file}"));
    } else if let Some(glob) = glob {
        out.push_str(&format!(" / glob `{glob}`"));
    }
    out.push_str("\n\n");
    if data.patch.is_none() {
        out.push_str(
            data.source_note
                .as_deref()
                .unwrap_or("Patch is unavailable."),
        );
    } else if patch.is_empty() {
        out.push_str("(no patch sections matched)\n");
    } else {
        out.push_str(patch);
    }
    out
}

fn filter_diff_data_by_glob(data: &mut DiffData, matcher: &globset::GlobMatcher) {
    data.rows.retain(|row| {
        matcher.is_match(&row.0)
            || row
                .4
                .as_deref()
                .map(|path| matcher.is_match(path))
                .unwrap_or(false)
    });
    if let Some(patch) = data.patch.take() {
        data.patch = Some(filter_patch(&patch, None, Some(matcher)));
    }
}

fn render_symbols(
    project: &str,
    number: i32,
    node_id: &str,
    data: &DiffData,
    glob: Option<&str>,
) -> String {
    let mut out = format!("# Symbols - {project}/{number} / {node_id}");
    if let Some(glob) = glob {
        out.push_str(&format!(" / glob `{glob}`"));
    }
    out.push_str("\n\n");
    if let Some(note) = &data.source_note {
        out.push_str(&format!("> {note}\n\n"));
    }
    if data.patch.is_none() {
        out.push_str("Changed files are unavailable, so no outlines were rendered.\n");
        return out;
    }

    let rows = dedupe_file_changes_by_path(&data.rows);
    if rows.is_empty() {
        out.push_str("No changed files matched the symbols projection.\n");
        return out;
    }

    let reader = &data.content_source;
    let mut blocks = Vec::with_capacity(rows.len());
    let mut rendered_count = 0usize;
    for row in rows {
        let path = &row.0;
        let status = row.1.as_str();
        let result = if matches!(status, "removed" | "deleted") {
            "(no current outline: file was removed)".to_string()
        } else if cairn_core::symbols::engine::lang_for_path(Path::new(path)).is_none() {
            "(no current outline: unsupported file grammar)".to_string()
        } else {
            match reader.read_path(path) {
                Err(reason) => format!("(no current outline: source unavailable: {reason})"),
                Ok(bytes) if bytes.contains(&0) => {
                    "(no current outline: binary content contains NUL bytes)".to_string()
                }
                Ok(bytes) => {
                    let source = String::from_utf8_lossy(&bytes);
                    let outline = cairn_core::symbols::outline::outline_text(
                        &source,
                        cairn_core::symbols::engine::lang_for_path(Path::new(path)),
                    );
                    if outline.is_empty() {
                        "(no current outline: supported file has no extractable outline entries)"
                            .to_string()
                    } else {
                        rendered_count += 1;
                        outline
                    }
                }
            }
        };
        blocks.push(format!("{path}\n{result}"));
    }

    if rendered_count == 0 {
        out.push_str(
            "No structural outline entries were rendered; file-specific reasons follow.\n\n",
        );
    }
    out.push_str(&blocks.join("\n\n"));
    out.push('\n');
    out
}

fn render_check(project: &str, number: i32, node_id: &str, data: &DiffData) -> String {
    let mut out = format!("# Diff Check - {project}/{number} / {node_id}\n\n");
    if let Some(note) = &data.source_note {
        out.push_str(&format!("> {note}\n\n"));
    }
    out.push_str(&format!("- Working copy: {}\n", data.check.workspace_state));
    if data.patch.is_none() {
        out.push_str("- Added-line scans: unavailable\n");
        return out;
    }
    if !data.check.dirty_paths.is_empty() {
        for path in &data.check.dirty_paths {
            out.push_str(&format!("  - `{path}`\n"));
        }
    }
    if data.check.conflicted_files.is_empty() && data.check.conflicted_commits.is_empty() {
        out.push_str("- Jujutsu conflicts: none\n");
    } else {
        out.push_str("- Jujutsu conflicts:\n");
        for path in &data.check.conflicted_files {
            out.push_str(&format!("  - `@`: `{path}`\n"));
        }
        for commit in &data.check.conflicted_commits {
            out.push_str(&format!(
                "  - `{}` / `{}` {}{}\n",
                commit.commit_id,
                commit.change_id,
                commit.description,
                if commit.files.is_empty() {
                    String::new()
                } else {
                    format!(" ({})", commit.files.join(", "))
                }
            ));
        }
    }
    push_findings(
        &mut out,
        "Literal conflict markers",
        &data.check.marker_findings,
        data.check.marker_total,
    );
    push_findings(
        &mut out,
        "Trailing whitespace on added lines",
        &data.check.whitespace_findings,
        data.check.whitespace_total,
    );
    out
}

fn push_findings(out: &mut String, label: &str, findings: &[LineFinding], total: usize) {
    if total == 0 {
        out.push_str(&format!("- {label}: none\n"));
        return;
    }
    out.push_str(&format!("- {label}: {total}\n"));
    for finding in findings {
        out.push_str(&format!(
            "  - `{}:{}` {}\n",
            finding.path, finding.line, finding.detail
        ));
    }
    if total > findings.len() {
        out.push_str(&format!(
            "  - … {} more (capped at {FINDING_CAP})\n",
            total - findings.len()
        ));
    }
}

pub(super) fn short(value: Option<&str>) -> &str {
    let value = value.unwrap_or("unavailable");
    value.get(..value.len().min(12)).unwrap_or(value)
}

pub(super) fn escape_table(value: &str) -> String {
    value.replace('|', "\\|").replace('\n', " ")
}

pub(super) fn filter_patch(
    patch: &str,
    file: Option<&str>,
    glob: Option<&globset::GlobMatcher>,
) -> String {
    split_patch_sections(patch)
        .into_iter()
        .filter(|section| {
            let files = cairn_core_base::jj::parse_git_patch(section);
            files.iter().any(|change| {
                let exact = file
                    .map(|path| {
                        change.path == path || change.previous_path.as_deref() == Some(path)
                    })
                    .unwrap_or(true);
                let glob_match = glob
                    .map(|matcher| {
                        matcher.is_match(&change.path)
                            || change
                                .previous_path
                                .as_deref()
                                .map(|path| matcher.is_match(path))
                                .unwrap_or(false)
                    })
                    .unwrap_or(true);
                exact && glob_match
            })
        })
        .collect()
}

fn split_patch_sections(patch: &str) -> Vec<&str> {
    let mut starts = patch
        .match_indices("diff --git ")
        .filter(|(index, _)| *index == 0 || patch.as_bytes().get(index - 1) == Some(&b'\n'))
        .map(|(index, _)| index)
        .collect::<Vec<_>>();
    if starts.is_empty() {
        return Vec::new();
    }
    starts.push(patch.len());
    starts
        .windows(2)
        .map(|window| &patch[window[0]..window[1]])
        .collect()
}

fn marker_at_line_start(line: &str) -> Option<&'static str> {
    ["<<<<<<<", "=======", ">>>>>>>"]
        .into_iter()
        .find(|marker| line.starts_with(marker))
}

#[derive(Debug, Clone, Copy)]
enum ScanKind {
    Marker,
    Whitespace,
}

fn scan_added_lines(patch: &str, kind: ScanKind, cap: Option<usize>) -> (Vec<LineFinding>, usize) {
    let mut findings = Vec::new();
    let mut total = 0;
    for section in split_patch_sections(patch) {
        let path = cairn_core_base::jj::parse_git_patch(section)
            .into_iter()
            .next()
            .map(|change| change.path)
            .unwrap_or_else(|| "unknown".to_string());
        let mut new_line = 0usize;
        let mut in_hunk = false;
        for line in section.lines() {
            if line.starts_with("@@ ") {
                new_line = parse_new_hunk_start(line).unwrap_or(0);
                in_hunk = true;
                continue;
            }
            if !in_hunk || line.starts_with("\\ No newline") {
                continue;
            }
            if let Some(content) = line.strip_prefix('+') {
                let detail = match kind {
                    ScanKind::Marker => marker_at_line_start(content).map(str::to_string),
                    ScanKind::Whitespace => (content.ends_with(' ') || content.ends_with('\t'))
                        .then(|| "trailing whitespace".to_string()),
                };
                if let Some(detail) = detail {
                    total += 1;
                    if cap.is_none_or(|cap| findings.len() < cap) {
                        findings.push(LineFinding {
                            path: path.clone(),
                            line: new_line,
                            detail,
                        });
                    }
                }
                new_line += 1;
            } else if line.starts_with('-') {
                // Deleted lines do not advance the new-file line number.
            } else {
                new_line += 1;
            }
        }
    }
    (findings, total)
}

fn parse_new_hunk_start(header: &str) -> Option<usize> {
    let plus = header
        .split_whitespace()
        .find(|part| part.starts_with('+'))?;
    plus.trim_start_matches('+').split(',').next()?.parse().ok()
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_codec::packfile::build_execution_pack;
    use cairn_codec::testutil::{commit_all, git, init_repo, write_file};

    fn test_data(content_source: DiffContentSource, rows: Vec<FileChangeRow>) -> DiffData {
        DiffData {
            source_note: None,
            content_source,
            base_branch: "main".to_string(),
            fork_point: Some("0123456789abcdef".to_string()),
            base_head: Some("abcdefabcdef0123".to_string()),
            current_revision: Some("fedcba9876543210".to_string()),
            branch: Some("agent/cairn-42-builder".to_string()),
            commits_ahead: Some(1),
            rows,
            binary: BinarySizes::new(),
            patch: Some(String::new()),
            commits: None,
            check: CheckData {
                workspace_state: "clean".to_string(),
                ..CheckData::default()
            },
        }
    }

    fn changed(path: &str, status: &str, previous_path: Option<&str>) -> FileChangeRow {
        (
            path.to_string(),
            status.to_string(),
            Some(2),
            Some(1),
            previous_path.map(str::to_string),
        )
    }

    #[test]
    fn summary_links_stay_on_the_addressed_node() {
        let data = test_data(
            DiffContentSource::Unavailable {
                reason: "test source unavailable".to_string(),
            },
            vec![changed("src/lib.rs", "modified", None)],
        );

        let rendered = render_summary("cairn", 42, 7, "sibling", &data);
        let base = "cairn://p/cairn/42/7/sibling/diff";
        assert!(rendered.contains(&format!("`{base}?view=patch&file=PATH`")));
        assert!(!rendered.contains("cairn:~/diff"));
    }

    #[test]
    fn summary_marks_binary_rows_from_codec_metadata() {
        let mut data = test_data(
            DiffContentSource::Unavailable {
                reason: "test source unavailable".to_string(),
            },
            vec![
                (
                    "pkg/a.wasm".to_string(),
                    "modified".to_string(),
                    Some(0),
                    Some(0),
                    None,
                ),
                changed("src/lib.rs", "modified", None),
            ],
        );
        data.binary
            .insert("pkg/a.wasm".to_string(), (Some(42_188), Some(42_496)));

        let rendered = render_summary("cairn", 42, 1, "builder", &data);
        assert!(
            rendered.contains("| pkg/a.wasm | modified | binary, 41.2 KiB → 41.5 KiB |"),
            "{rendered}"
        );
        assert!(
            rendered.contains("| src/lib.rs | modified | +2 -1 |"),
            "{rendered}"
        );
        assert!(rendered.contains("**2 files, +2 -1**"), "{rendered}");
    }

    #[test]
    fn symbols_render_only_changed_supported_sources() {
        let temp = tempfile::tempdir().unwrap();
        write_file(temp.path(), "src/changed.rs", b"pub fn changed() {}\n");
        write_file(
            temp.path(),
            "src/changed.ts",
            b"export class ChangedTs { run(): void {} }\n",
        );
        write_file(temp.path(), "src/unchanged.rs", b"pub fn unchanged() {}\n");
        let data = test_data(
            DiffContentSource::Live {
                worktree: temp.path().to_path_buf(),
            },
            vec![
                changed("src/changed.rs", "modified", None),
                changed("src/changed.ts", "added", None),
            ],
        );

        let rendered = render_symbols("cairn", 42, "builder", &data, None);
        assert!(rendered.contains("src/changed.rs\n1:pub fn changed()"));
        assert!(
            rendered.contains("src/changed.ts\n1:class ChangedTs"),
            "{rendered}"
        );
        assert!(!rendered.contains("unchanged"));
    }

    #[test]
    fn symbols_accounts_for_every_non_rendered_file() {
        let temp = tempfile::tempdir().unwrap();
        write_file(temp.path(), "binary.rs", b"pub fn binary() {}\0");
        write_file(temp.path(), "empty.rs", b"// no declarations\n");
        let data = test_data(
            DiffContentSource::Live {
                worktree: temp.path().to_path_buf(),
            },
            vec![
                changed("removed.rs", "removed", None),
                changed("notes.txt", "modified", None),
                changed("binary.rs", "modified", None),
                changed("missing.rs", "modified", None),
                changed("empty.rs", "modified", None),
            ],
        );

        let rendered = render_symbols("cairn", 42, "builder", &data, None);
        assert!(rendered.contains("removed.rs\n(no current outline: file was removed)"));
        assert!(rendered.contains("notes.txt\n(no current outline: unsupported file grammar)"));
        assert!(
            rendered.contains("binary.rs\n(no current outline: binary content contains NUL bytes)")
        );
        assert!(rendered.contains("missing.rs\n(no current outline: source unavailable:"));
        assert!(rendered.contains(
            "empty.rs\n(no current outline: supported file has no extractable outline entries)"
        ));
    }

    #[test]
    fn rename_glob_selects_previous_path_but_outlines_current_path() {
        let temp = tempfile::tempdir().unwrap();
        write_file(temp.path(), "src/new.rs", b"pub fn renamed() {}\n");
        let mut data = test_data(
            DiffContentSource::Live {
                worktree: temp.path().to_path_buf(),
            },
            vec![changed("src/new.rs", "renamed", Some("legacy/selected.rs"))],
        );
        let matcher = GlobBuilder::new("legacy/**/*.rs")
            .literal_separator(false)
            .build()
            .unwrap()
            .compile_matcher();
        filter_diff_data_by_glob(&mut data, &matcher);

        let rendered = render_symbols("cairn", 42, "builder", &data, Some("legacy/**/*.rs"));
        assert!(rendered.contains("src/new.rs\n1:pub fn renamed()"));
        assert!(!rendered.contains("legacy/selected.rs\n"));
    }

    #[test]
    fn unavailable_range_is_not_rendered_as_an_empty_change_set() {
        let data = unavailable_data(
            DiffCoords {
                base_branch: "main".to_string(),
                branch: Some("agent/cairn-42-builder".to_string()),
            },
            "no range".to_string(),
        );
        let summary = render_summary("cairn", 42, 1, "builder", &data);
        assert!(summary.contains("Diff unavailable: no range."));
        assert!(summary.contains("Changed files are unavailable."));
        assert!(!summary.contains("0 files"));
        assert!(!summary.contains("No changes in the node range"));
        let check = render_check("cairn", 42, "builder", &data);
        assert!(check.contains("Added-line scans: unavailable"));
        assert!(!check.contains("Trailing whitespace on added lines: none"));
    }

    #[test]
    fn live_and_archived_sources_render_identical_outlines() {
        let origin = tempfile::tempdir().unwrap();
        init_repo(origin.path());
        write_file(origin.path(), "README.md", b"base\n");
        let anchor = commit_all(origin.path(), "base");

        let worktree = tempfile::tempdir().unwrap();
        git(
            origin.path(),
            &[
                "clone",
                "-q",
                origin.path().to_str().unwrap(),
                worktree.path().to_str().unwrap(),
            ],
        );
        git(worktree.path(), &["checkout", "-q", "-b", "work"]);
        write_file(worktree.path(), "src/lib.rs", b"pub struct Shared;\n");
        let tip = commit_all(worktree.path(), "add shared source");
        let (pack, index) =
            build_execution_pack(worktree.path(), &[tip.as_str()], &[anchor.as_str(), "main"])
                .unwrap()
                .unwrap();
        let rows = vec![changed("src/lib.rs", "added", None)];
        let live = test_data(
            DiffContentSource::Live {
                worktree: worktree.path().to_path_buf(),
            },
            rows.clone(),
        );
        let archived = test_data(
            DiffContentSource::Store {
                store: Box::new(ObjectStore::new(origin.path(), Some((pack, index))).unwrap()),
                tip_sha: tip,
            },
            rows,
        );

        assert_eq!(
            render_symbols("cairn", 42, "builder", &live, None),
            render_symbols("cairn", 42, "builder", &archived, None)
        );
    }

    #[test]
    fn symbols_name_an_unreadable_source_per_file() {
        let rows = vec![changed("src/lib.rs", "modified", None)];
        let data = test_data(
            DiffContentSource::Unavailable {
                reason: "store could not be opened".to_string(),
            },
            rows,
        );

        let symbols = render_symbols("cairn", 42, "builder", &data, None);
        assert!(symbols.contains(
            "src/lib.rs\n(no current outline: source unavailable: store could not be opened)"
        ));
    }

    #[test]
    fn patch_splits_and_scopes_by_file() {
        let patch = "diff --git a/a.txt b/a.txt\n--- a/a.txt\n+++ b/a.txt\n@@ -1 +1 @@\n-old\n+new\ndiff --git a/b.txt b/b.txt\n--- a/b.txt\n+++ b/b.txt\n@@ -0,0 +1 @@\n+fresh\n";
        let scoped = filter_patch(patch, Some("b.txt"), None);
        assert!(!scoped.contains("a/a.txt"));
        assert!(scoped.contains("b/b.txt"));
    }

    #[test]
    fn whitespace_scanner_checks_added_lines_only() {
        let patch = "diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -10,2 +10,3 @@\n-old \n context\n+clean\n+bad \n";
        let (findings, total) = scan_added_lines(patch, ScanKind::Whitespace, Some(100));
        assert_eq!(total, 1);
        assert_eq!(findings[0].path, "x");
        assert_eq!(findings[0].line, 12);

        let many = format!(
            "diff --git a/x b/x\n--- a/x\n+++ b/x\n@@ -0,0 +1,105 @@\n{}",
            "+bad \n".repeat(105)
        );
        let (bounded, total) = scan_added_lines(&many, ScanKind::Whitespace, Some(FINDING_CAP));
        assert_eq!((bounded.len(), total), (100, 105));
        let (whole, total) = scan_added_lines(&many, ScanKind::Whitespace, None);
        assert_eq!((whole.len(), total), (105, 105));
    }
}
