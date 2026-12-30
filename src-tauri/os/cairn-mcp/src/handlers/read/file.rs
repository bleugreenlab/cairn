use crate::handlers::read::{error_segment, Produced};
use cairn_common::query::file_read_accepted_keys;
use cairn_common::query::{split_target_query, QueryParam};
use cairn_common::read::{ImageBlock, NaturalUnit, ReadSegment, SegmentKind, SegmentMeta};
use cairn_core::internal::authorization::protected::{read_guard, HostWalk};
use cairn_core::internal::callback::target::invalid_target_error;
use cairn_core::internal::callback::types::{
    IssueHistoryMode, McpCallbackRequest, ReadFilePayload,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::git::file_targets::validate_read_path;
use cairn_core_base::git::overlay::ProjectOverlayRegistry;
use cairn_core_base::storage::render::ReadComposition;
use cairn_uri::{build_issue_uri, classify_uri, CairnResource};
use serde::Serialize;

const LARGE_FILE_THRESHOLD: u64 = 250_000;

fn glob_elision_for(request: &McpCallbackRequest) -> Option<u64> {
    request.is_model_facing().then_some(LARGE_FILE_THRESHOLD)
}

#[derive(Debug, Clone, Copy)]
struct GlobShape<'a> {
    offset: Option<i64>,
    limit: Option<usize>,
    output_mode: Option<&'a str>,
    elide_over: Option<u64>,
}

fn large_file_note(bytes: u64) -> String {
    format!("(file is large: {bytes} bytes — read it directly with offset/limit to view)")
}

fn glob_content_body(bytes: Vec<u8>, elide_over: Option<u64>) -> String {
    let size = bytes.len() as u64;
    if elide_over.is_some_and(|limit| size > limit) {
        large_file_note(size)
    } else {
        String::from_utf8(bytes).unwrap_or_else(|error| format!("(failed to read: {error})"))
    }
}

const MAT_LEVEL5_MAGIC: &[u8] = b"MATLAB 5.0 MAT-file";
const HDF5_MAGIC: &[u8] = b"\x89HDF\r\n\x1a\n";

fn render_mat_file_summary(path: &std::path::Path, bytes: &[u8]) -> Option<Result<String, String>> {
    if !path
        .extension()
        .and_then(|extension| extension.to_str())
        .is_some_and(|extension| extension.eq_ignore_ascii_case("mat"))
    {
        return None;
    }

    if bytes.starts_with(MAT_LEVEL5_MAGIC) {
        return Some(render_level5_mat_summary(bytes));
    }

    let hdf5_offset = bytes
        .windows(HDF5_MAGIC.len())
        .take(513)
        .position(|window| window == HDF5_MAGIC);
    if let Some(offset) = hdf5_offset {
        let creation_info = String::from_utf8_lossy(&bytes[..offset.min(128)])
            .trim_matches(['\0', ' '])
            .to_string();
        let mut summary = "MAT-file format: MATLAB v7.3 (HDF5)".to_string();
        if !creation_info.is_empty() {
            summary.push_str("\nHeader: ");
            summary.push_str(&creation_info);
        }
        summary.push_str(
            "\n\nFull variable inspection requires the bundled reader:\n\
             `run {target:\"cairn://skills/matlab/scripts/inspect-mat.py\", payload:{args:[\"<path>\"]}}`",
        );
        return Some(Ok(summary));
    }

    None
}

fn render_level5_mat_summary(bytes: &[u8]) -> Result<String, String> {
    let mat = matfile::MatFile::parse(std::io::Cursor::new(bytes))
        .map_err(|error| format!("{error:?}"))?;
    let mut lines = vec!["MAT-file format: MATLAB Level 5 (v7.2 or earlier)".to_string()];
    if mat.arrays().is_empty() {
        lines.push("Variables: (no supported numeric arrays)".to_string());
    } else {
        lines.push("Variables:".to_string());
        for array in mat.arrays() {
            let (class, preview, complex) = numeric_preview(array.data());
            let dimensions = array
                .size()
                .iter()
                .map(usize::to_string)
                .collect::<Vec<_>>()
                .join(" × ");
            let complex_suffix = if complex { ", complex" } else { "" };
            lines.push(format!(
                "- `{}`: {} [{}]{}; preview: [{}]",
                array.name(),
                class,
                dimensions,
                complex_suffix,
                preview
            ));
        }
    }
    Ok(lines.join("\n"))
}

fn numeric_preview(data: &matfile::NumericData) -> (&'static str, String, bool) {
    macro_rules! preview {
        ($class:literal, $real:expr, $imag:expr) => {{
            let values = $real
                .iter()
                .take(8)
                .map(ToString::to_string)
                .collect::<Vec<_>>();
            let omitted = $real.len().saturating_sub(values.len());
            let mut rendered = values.join(", ");
            if omitted > 0 {
                rendered.push_str(&format!(", … (+{omitted})"));
            }
            ($class, rendered, $imag.is_some())
        }};
    }
    match data {
        matfile::NumericData::Int8 { real, imag } => preview!("int8", real, imag),
        matfile::NumericData::UInt8 { real, imag } => preview!("uint8", real, imag),
        matfile::NumericData::Int16 { real, imag } => preview!("int16", real, imag),
        matfile::NumericData::UInt16 { real, imag } => preview!("uint16", real, imag),
        matfile::NumericData::Int32 { real, imag } => preview!("int32", real, imag),
        matfile::NumericData::UInt32 { real, imag } => preview!("uint32", real, imag),
        matfile::NumericData::Int64 { real, imag } => preview!("int64", real, imag),
        matfile::NumericData::UInt64 { real, imag } => preview!("uint64", real, imag),
        matfile::NumericData::Single { real, imag } => preview!("single", real, imag),
        matfile::NumericData::Double { real, imag } => preview!("double", real, imag),
    }
}

struct BranchReadContext {
    service: super::object_read::ObjectReadService,
    repo_path: String,
    project_id: String,
    repository_path: std::path::PathBuf,
    default_commit_id: String,
}

struct IgnoredMaterializationRead {
    project_id: String,
    repo_path: String,
    commit_id: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BranchGrepTarget {
    SingleFile,
    Tree,
}

fn classify_branch_grep_target(context: &BranchReadContext) -> Result<BranchGrepTarget, String> {
    match object_target_kind(
        &context.service,
        context.service.commit_id(),
        &context.repo_path,
    ) {
        Ok(BranchTargetKind::File) => Ok(BranchGrepTarget::SingleFile),
        Ok(BranchTargetKind::Directory) => Ok(BranchGrepTarget::Tree),
        Err(object_error) => {
            if context
                .service
                .is_ignored_path(&context.repo_path)
                .map_err(|error| error.to_string())?
            {
                // WHY: an ignored logical target's runner-side path is absent by
                // design; consulting the process cwd would make it a tree grep.
                Ok(BranchGrepTarget::SingleFile)
            } else {
                Err(object_error.to_string())
            }
        }
    }
}

fn resolve_grep_target_mode(
    branch_target: Option<BranchGrepTarget>,
    full_path: &std::path::Path,
    payload: &crate::handlers::search::GrepPayload,
) -> (bool, String) {
    let single_file = branch_target
        .map(|target| target == BranchGrepTarget::SingleFile)
        // WHY: a logical target's `full_path` is repository-relative and never
        // exists under the process cwd, so stat only without a classification.
        .unwrap_or_else(|| full_path.is_file())
        && payload.glob.is_none()
        && payload.file_type.is_none();
    let requested_context = payload.context.is_some()
        || payload.context_alias.is_some()
        || payload.after_context.is_some()
        || payload.before_context.is_some();
    let mode = crate::handlers::search::resolve_grep_output_mode(
        payload.output_mode.as_deref(),
        requested_context,
        single_file,
    )
    .to_string();
    (single_file, mode)
}

fn classify_branch_direct_read(
    context: &BranchReadContext,
) -> Result<Result<Vec<u8>, IgnoredMaterializationRead>, String> {
    match context.service.bytes() {
        Ok(bytes) => Ok(Ok(bytes)),
        Err(object_error) => {
            if !context
                .service
                .is_ignored_path(&context.repo_path)
                .map_err(|error| error.to_string())?
            {
                return Err(object_error.to_string());
            }
            Ok(Err(IgnoredMaterializationRead {
                project_id: context.project_id.clone(),
                repo_path: context.repo_path.clone(),
                commit_id: context.service.commit_id().to_string(),
            }))
        }
    }
}

async fn resolve_branch_direct_read(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    classified: Result<Result<Vec<u8>, IgnoredMaterializationRead>, String>,
) -> Result<Vec<u8>, String> {
    match classified? {
        Ok(bytes) => Ok(bytes),
        Err(plan) => read_ignored_materialization(orch, request, plan).await,
    }
}

async fn read_ignored_materialization(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    plan: IgnoredMaterializationRead,
) -> Result<Vec<u8>, String> {
    let (run, _) = cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await?;
    if run.project_id != plan.project_id {
        return Err("This file belongs to a different project than this run.".into());
    }
    let repository = cairn_common::executor_protocol::RepositoryIdentity {
        project_id: plan.project_id.clone(),
        repository_id: plan.project_id.clone(),
        object_format: cairn_common::executor_protocol::GitObjectFormat::Sha1,
    };
    let candidate = orch
        .fleet
        .select_materialization_read_candidate(
            &run.run_id,
            &run.job_id,
            &run.project_id,
            &repository,
            &plan.commit_id,
        )
        .map_err(|kind| format!("{kind:?}"))?;
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64;
    let result = orch
        .fleet
        .read_resident_materialization(
            &candidate.executor_id,
            candidate.generation,
            cairn_common::executor_protocol::MaterializationReadRequest {
                fence: candidate.fence,
                cell_id: candidate.cell_id,
                project_id: run.project_id,
                repository,
                base_commit: plan.commit_id,
                materialization_generation: candidate.materialization_generation,
                path: plan.repo_path,
                deadline_unix_ms: now.saturating_add(30_000),
                byte_cap: 32 * 1024 * 1024,
            },
        )
        .await;
    match result {
        cairn_common::executor_protocol::MaterializationReadResult::Bytes { bytes } => Ok(bytes),
        cairn_common::executor_protocol::MaterializationReadResult::Failed { kind, diagnostic } => {
            Err(format!("{kind:?}: {diagnostic}"))
        }
    }
}

fn overlay_entries(
    overlays: &ProjectOverlayRegistry,
    context: &BranchReadContext,
) -> Result<Vec<super::object_read::ContentEntry>, String> {
    overlays
        .entries(
            &context.project_id,
            &context.repository_path,
            &context.default_commit_id,
            context.service.commit_id(),
            context.service.prefix(),
            context.service.limits(),
        )
        .map_err(|error| error.to_string())
}

fn load_overlay_entries(
    overlays: &ProjectOverlayRegistry,
    context: &BranchReadContext,
    entries: &[super::object_read::ContentEntry],
) -> Result<Vec<(String, Vec<u8>)>, String> {
    overlays
        .load_entries(
            &context.project_id,
            &context.repository_path,
            entries,
            context.service.limits(),
        )
        .map_err(|error| error.to_string())
}

struct GlobProjection {
    body: String,
    files: usize,
    paths: Vec<String>,
    timed_out: bool,
    notice: Option<&'static str>,
}

#[derive(Debug, Default)]
pub(crate) struct TreeFound {
    pub commit: Option<String>,
    pub project_id: Option<String>,
    pub files: usize,
    pub hits: Vec<(String, Option<u64>)>,
    pub stopped: bool,
}

impl TreeFound {
    fn at(
        context: Option<&BranchReadContext>,
        files: usize,
        hits: Vec<(String, Option<u64>)>,
    ) -> Self {
        Self {
            commit: context.map(|context| context.service.commit_id().to_string()),
            project_id: context.map(|context| context.project_id.clone()),
            files,
            hits,
            stopped: false,
        }
    }
}

fn at_lines(hits: &[(String, u64)]) -> Vec<(String, Option<u64>)> {
    hits.iter()
        .map(|(path, line)| (path.clone(), Some(*line)))
        .collect()
}

pub(crate) struct FileQuery {
    pub uri: String,
    pub identity: String,
    pub projection: ReadProjection,
    pub issue_history: Option<IssueHistoryMode>,
    pub offset: Option<i64>,
    pub limit: Option<usize>,
    pub branch: Option<String>,
    pub char_offset: Option<usize>,
    pub search: Option<SearchShape>,
    pub stop_at_tree: bool,
}

pub(crate) struct SearchShape {
    pub label: crate::handlers::search::PathLabel,
    pub offset: usize,
    pub limit: Option<u32>,
}

fn invalid_glob_output_mode(mode: &str) -> String {
    format!("Invalid output_mode '{mode}'. Must be 'content', 'files_with_matches', or 'count'.")
}

fn run_overlay_glob_projection(
    files: Vec<super::object_read::ContentEntry>,
    prefix: &str,
    pattern: &str,
    shape: GlobShape<'_>,
    load: impl FnOnce(&[super::object_read::ContentEntry]) -> Result<Vec<(String, Vec<u8>)>, String>,
) -> Result<GlobProjection, String> {
    let GlobShape {
        offset,
        limit,
        output_mode,
        elide_over,
    } = shape;
    let matcher = cairn_symbols::search_util::build_glob_matcher(pattern)?;
    let mut files: Vec<_> = files
        .into_iter()
        .filter(|entry| {
            matcher.is_match(&entry.path)
                || std::path::Path::new(&entry.path)
                    .file_name()
                    .is_some_and(|name| matcher.is_match(name))
        })
        .collect();
    files.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
    if files.is_empty() {
        return Ok(GlobProjection {
            body: crate::handlers::search::glob_no_matches_body(pattern, prefix),
            files: 0,
            paths: Vec::new(),
            timed_out: false,
            notice: None,
        });
    }
    let paths = files.iter().map(|entry| entry.path.clone()).collect();

    let start = resolve_offset(offset, files.len());
    let files: Vec<_> = files
        .into_iter()
        .skip(start)
        .take(limit.unwrap_or(usize::MAX))
        .collect();
    let matched = files.len();
    let body = match output_mode.unwrap_or("files_with_matches") {
        "files_with_matches" => files
            .iter()
            .map(|entry| entry.path.as_str())
            .collect::<Vec<_>>()
            .join("\n"),
        "count" => files
            .iter()
            .map(|entry| format!("{}:1", entry.path))
            .collect::<Vec<_>>()
            .join("\n"),
        "content" => load(&files)?
            .into_iter()
            .map(|(path, bytes)| {
                let body = glob_content_body(bytes, elide_over);
                format!("=== {path} ===\n{body}")
            })
            .collect::<Vec<_>>()
            .join("\n\n"),
        other => return Err(invalid_glob_output_mode(other)),
    };
    Ok(GlobProjection {
        body,
        files: matched,
        paths,
        timed_out: false,
        notice: None,
    })
}

fn overlay_outline_files(
    overlays: &ProjectOverlayRegistry,
    context: &BranchReadContext,
    glob: Option<&str>,
) -> Result<Vec<(String, Vec<u8>)>, String> {
    let entries = cairn_core::symbols::walk::select_entries(
        overlay_entries(overlays, context)?,
        |entry| entry.path.as_str(),
        glob,
    )?;
    load_overlay_entries(overlays, context, &entries)
}

fn get_image_mime_type(path: &std::path::Path) -> Option<&'static str> {
    match path.extension()?.to_str()?.to_lowercase().as_str() {
        "png" => Some("image/png"),
        "jpg" | "jpeg" => Some("image/jpeg"),
        "gif" => Some("image/gif"),
        "webp" => Some("image/webp"),
        _ => None,
    }
}

fn object_text_files(
    service: &super::object_read::ObjectReadService,
) -> Result<Vec<(String, String)>, String> {
    Ok(service
        .files()
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter_map(|(path, bytes)| String::from_utf8(bytes).ok().map(|text| (path, text)))
        .collect())
}

fn run_object_ast(
    service: &super::object_read::ObjectReadService,
    repo_path: &str,
    pattern: &str,
    search_tree: impl FnOnce() -> Result<cairn_core::symbols::render::Rendered, String>,
) -> Result<(cairn_core::symbols::render::Rendered, bool), String> {
    if service.entries().is_ok() {
        Ok((search_tree()?, true))
    } else {
        let source = String::from_utf8(service.bytes().map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
        Ok((
            cairn_core::symbols::search::search_text(
                repo_path,
                &source,
                cairn_core::symbols::engine::lang_for_path(std::path::Path::new(repo_path)),
                pattern,
            ),
            false,
        ))
    }
}

fn run_object_outline(
    service: &super::object_read::ObjectReadService,
    repo_path: &str,
    glob: Option<&str>,
) -> Result<(cairn_core::symbols::render::Rendered, bool), String> {
    if service.entries().is_ok() {
        Ok((
            cairn_core::symbols::outline::outline_texts(&object_text_files(service)?, glob),
            true,
        ))
    } else {
        let source = String::from_utf8(service.bytes().map_err(|error| error.to_string())?)
            .map_err(|error| error.to_string())?;
        Ok((
            cairn_core::symbols::outline::outline_text_rendered(
                &source,
                cairn_core::symbols::engine::lang_for_path(std::path::Path::new(repo_path)),
            ),
            false,
        ))
    }
}

fn format_virtual_directory_listing(
    display_path: &std::path::Path,
    entries: Vec<(String, bool, u64)>,
) -> String {
    let mut dirs = Vec::new();
    let mut files = Vec::new();
    for (name, is_dir, size) in entries {
        if is_dir {
            dirs.push(name);
        } else {
            files.push((name, size));
        }
    }
    dirs.sort_by_key(|name| name.to_lowercase());
    files.sort_by_key(|(name, _)| name.to_lowercase());
    let mut output = format!("{}/\n", display_path.display());
    for name in dirs {
        output.push_str(&format!("  {name}/\n"));
    }
    for (name, size) in files {
        output.push_str(&format!("  {:<40} {}\n", name, format_file_size(size)));
    }
    output
}

#[cfg(test)]
fn run_object_glob_projection(
    service: &super::object_read::ObjectReadService,
    pattern: &str,
    shape: GlobShape<'_>,
) -> Result<String, String> {
    let GlobShape {
        offset,
        limit,
        output_mode,
        elide_over,
    } = shape;
    let matcher = cairn_symbols::search_util::build_glob_matcher(pattern)?;
    let mut files: Vec<_> = service
        .files()
        .map_err(|error| error.to_string())?
        .into_iter()
        .filter(|(path, _)| {
            matcher.is_match(path)
                || std::path::Path::new(path)
                    .file_name()
                    .is_some_and(|name| matcher.is_match(name))
        })
        .collect();
    files.sort_by(|a, b| a.0.cmp(&b.0));
    if files.is_empty() {
        return Ok(crate::handlers::search::glob_no_matches_body(
            pattern,
            service.prefix(),
        ));
    }
    let start = resolve_offset(offset, files.len());
    let files = files
        .into_iter()
        .skip(start)
        .take(limit.unwrap_or(usize::MAX));
    Ok(match output_mode.unwrap_or("files_with_matches") {
        "files_with_matches" => files.map(|(path, _)| path).collect::<Vec<_>>().join("\n"),
        "count" => files
            .map(|(path, _)| format!("{path}:1"))
            .collect::<Vec<_>>()
            .join("\n"),
        "content" => files
            .map(|(path, bytes)| {
                let body = glob_content_body(bytes, elide_over);
                format!("=== {path} ===\n{body}")
            })
            .collect::<Vec<_>>()
            .join("\n\n"),
        other => return Err(invalid_glob_output_mode(other)),
    })
}

#[derive(Debug, Clone)]
pub(crate) enum ReadProjection {
    None,
    Glob {
        pattern: String,
        offset: Option<i64>,
        limit: Option<usize>,
        output_mode: Option<String>,
    },
    Grep(crate::handlers::search::GrepPayload),
    Ast {
        pattern: String,
        glob: Option<String>,
    },
    Outline {
        glob: Option<String>,
    },
    Symbol(String),
}

type FileProjection = (
    ReadProjection,
    Option<IssueHistoryMode>,
    Option<i64>,
    Option<usize>,
    bool,
    Option<String>,
);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BranchTargetKind {
    File,
    Directory,
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct TextFileResponse {
    kind: &'static str,
    content: String,
    total_lines: usize,
    shown_lines: usize,
    offset: usize,
    limit: Option<usize>,
    #[serde(skip_serializing_if = "Option::is_none")]
    history: Option<String>,
}

fn find_query_value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .rev()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

fn parse_optional_i64(value: Option<&str>, key: &str) -> Result<Option<i64>, String> {
    value
        .map(|value| {
            value
                .parse::<i64>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}

fn parse_optional_usize(value: Option<&str>, key: &str) -> Result<Option<usize>, String> {
    value
        .map(|value| {
            value
                .parse::<usize>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}

fn parse_issue_history_query(value: Option<&str>) -> Result<Option<IssueHistoryMode>, String> {
    value
        .map(|value| match value {
            "true" | "minimal" => Ok(IssueHistoryMode::Minimal),
            "verbose" => Ok(IssueHistoryMode::Verbose),
            _ => Err(format!(
                "Invalid value for query parameter 'issue_history': {value}"
            )),
        })
        .transpose()
}

fn branch_repo_path(relative_path: &str) -> Result<&str, String> {
    if std::path::Path::new(relative_path).is_absolute() || relative_path.contains("..") {
        return Err(
            "?branch is only supported for repository-relative logical file: targets".to_string(),
        );
    }
    Ok(relative_path)
}

fn object_target_kind(
    service: &super::object_read::ObjectReadService,
    rev: &str,
    repo_path: &str,
) -> Result<BranchTargetKind, String> {
    if repo_path.is_empty() {
        return Ok(BranchTargetKind::Directory);
    }
    if service.entries().is_ok() {
        Ok(BranchTargetKind::Directory)
    } else {
        match service.bytes() {
            Ok(_) => return Ok(BranchTargetKind::File),
            Err(cairn_codec::objects::ObjectReadError::PathNotFound(_)) => {}
            Err(error) => return Err(error.to_string()),
        }
        let candidates = if repo_path.contains("..") {
            Vec::new()
        } else {
            service.paths_ending_with(repo_path).unwrap_or_default()
        };
        let hint = match candidates.as_slice() {
            [only] => format!(
                "\n{}{only}",
                cairn_core_base::git::file_targets::UNIQUE_SUFFIX_LINE
            ),
            [] => String::new(),
            several => format!(
                "\nFiles whose path ends in it: {}",
                several
                    .iter()
                    .take(5)
                    .map(|path| format!("file:{path}"))
                    .collect::<Vec<_>>()
                    .join(", ")
            ),
        };
        Err(format!(
            "{} at branch/rev '{rev}': file:{repo_path}{hint}",
            cairn_core_base::git::file_targets::MISSING_PATH
        ))
    }
}

fn resolve_offset(offset: Option<i64>, total_lines: usize) -> usize {
    match offset.unwrap_or(0) {
        raw if raw < 0 => cairn_core::internal::resource_support::paging::tail_start(
            raw.unsigned_abs(),
            total_lines,
        ),
        raw => (raw as usize).min(total_lines),
    }
}

fn render_text_from_bytes(
    bytes: &[u8],
    offset: Option<i64>,
    limit: Option<usize>,
    char_offset: Option<usize>,
) -> std::io::Result<TextFileResponse> {
    use std::io::BufRead;

    // WHY: the in-memory cursor keeps `read_line` semantics (UTF-8 validation,
    // final-line counting) byte for byte; archived render shas depend on it.
    let total_lines = {
        let mut reader = std::io::BufReader::new(std::io::Cursor::new(bytes));
        let mut line = String::new();
        let mut count = 0usize;
        loop {
            line.clear();
            if reader.read_line(&mut line)? == 0 {
                break;
            }
            count += 1;
        }
        count
    };

    let offset = resolve_offset(offset, total_lines);
    let mut reader = std::io::BufReader::new(std::io::Cursor::new(bytes));
    let mut line = String::new();
    let mut content = String::new();
    let mut index = 0usize;
    let mut shown = 0usize;

    loop {
        line.clear();
        if reader.read_line(&mut line)? == 0 {
            break;
        }
        if index >= offset {
            if limit.is_some_and(|limit| shown >= limit) {
                break;
            }
            let line_text = line.trim_end_matches(['\r', '\n']);
            let formatted = if shown == 0 {
                if let Some(skip) = char_offset {
                    let trimmed: String = line_text.chars().skip(skip).collect();
                    format!("{:>6}\t{}", index + 1, trimmed)
                } else {
                    format!("{:>6}\t{}", index + 1, line_text)
                }
            } else {
                format!("{:>6}\t{}", index + 1, line_text)
            };
            if !content.is_empty() {
                content.push('\n');
            }
            content.push_str(&formatted);
            shown += 1;
        }
        index += 1;
    }

    Ok(TextFileResponse {
        kind: "text",
        content,
        total_lines,
        shown_lines: shown,
        offset,
        limit,
        history: None,
    })
}

struct ArchivedFileTarget {
    rel_path: String,
    projection: ReadProjection,
    offset: Option<i64>,
    limit: Option<usize>,
    char_offset: Option<usize>,
    branch: Option<String>,
}

fn parse_archived_file_target(target: &str) -> Result<ArchivedFileTarget, String> {
    let split = split_target_query(target)?;
    if !split.identity.starts_with("file:") {
        return Err(format!(
            "archival read target is not a filesystem read: {}",
            split.identity
        ));
    }
    let payload = ReadFilePayload {
        path: target.to_string(),
        offset: None,
        limit: None,
        issue_history: None,
    };
    let (projection, issue_history, offset, limit, _annotations, branch) =
        parse_file_projection(&split.params, &payload)?;
    if branch.is_some() && !matches!(projection, ReadProjection::Symbol(_)) {
        return Err("Archived file reconstruction does not support ?branch; branch reads are resolved live from jj".to_string());
    }
    if issue_history.is_some() {
        return Err(
            "archival read target requests issue_history, which is sourced from the DB, not the blob"
                .to_string(),
        );
    }
    let multi_file = match &projection {
        ReadProjection::Glob { .. } => Some("a glob projection"),
        ReadProjection::Ast { glob: Some(_), .. } => Some("a multi-file ast search (glob)"),
        ReadProjection::Outline { glob: Some(_) } => Some("a multi-file outline (glob)"),
        ReadProjection::Grep(grep) if grep.glob.is_some() || grep.file_type.is_some() => {
            Some("a multi-file grep (glob/type)")
        }
        _ => None,
    };
    if let Some(shape) = multi_file {
        return Err(format!(
            "archival read target uses {shape}, which is never gitcoord-addressed"
        ));
    }
    let char_offset = parse_optional_usize(
        find_query_value(&split.params, "char_offset"),
        "char_offset",
    )?;
    let rel_path = split
        .identity
        .strip_prefix("file:")
        .unwrap_or(&split.identity)
        .to_string();
    Ok(ArchivedFileTarget {
        rel_path,
        projection,
        offset,
        limit,
        char_offset,
        branch,
    })
}

pub(crate) fn archived_file_target_support(target: &str) -> Result<(), String> {
    if parse_archived_file_target(target)?.branch.is_some() {
        return Err("Archived branch reads retain their rendered text rather than using the run's file coordinates".into());
    }
    Ok(())
}

pub(crate) fn produce_archived_file_segment(
    target: &str,
    bytes: &[u8],
    composition: ReadComposition,
) -> Result<ReadSegment, String> {
    // WHY: archived renders must equal the live producer's byte for byte, so
    // they call its parser and renderers and never copy them.
    let ArchivedFileTarget {
        rel_path,
        projection,
        offset,
        limit,
        char_offset,
        branch,
    } = parse_archived_file_target(target)?;
    let uri = target.to_string();
    let rel_path = rel_path.as_str();
    let path = std::path::Path::new(rel_path);

    let text;
    let bytes = if matches!(projection, ReadProjection::Grep(_) | ReadProjection::None) {
        text = match crate::handlers::pdf::file_text_bytes(path, bytes) {
            Ok(text) => text,
            Err(error) => return Ok(error_segment(uri, error)),
        };
        &*text
    } else {
        bytes
    };

    match projection {
        ReadProjection::Glob { .. } => {
            unreachable!("parse_archived_file_target refuses glob projections")
        }
        ReadProjection::Ast { pattern, .. } => {
            let src = String::from_utf8_lossy(bytes);
            let lang = cairn_core::symbols::engine::lang_for_path(path);
            let rendered = cairn_core::symbols::search::search_text(rel_path, &src, lang, &pattern);
            let mut meta = SegmentMeta::new(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(rendered.matches);
            meta.file_count = None;
            Ok(ReadSegment::text(rendered.body, meta))
        }
        ReadProjection::Outline { .. } => {
            let src = String::from_utf8_lossy(bytes);
            let lang = cairn_core::symbols::engine::lang_for_path(path);
            let rendered = cairn_core::symbols::outline::outline_text_rendered(&src, lang);
            let mut meta = SegmentMeta::new(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(rendered.matches);
            meta.file_count = None;
            Ok(ReadSegment::text(rendered.body, meta))
        }
        ReadProjection::Symbol(name) => Ok(render_symbol_segment(
            uri,
            rel_path,
            branch.as_deref(),
            bytes,
            &name,
        )),
        ReadProjection::Grep(mut grep_payload) => {
            let (_single_file, effective_mode) =
                resolve_grep_target_mode(Some(BranchGrepTarget::SingleFile), path, &grep_payload);
            grep_payload.output_mode = Some(effective_mode.clone());

            let label = path
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            if composition == ReadComposition::Summer2026 {
                return Ok(super::summer2026::grep_segment(
                    uri,
                    bytes,
                    &label,
                    &grep_payload,
                ));
            }
            let window = match crate::handlers::search::render_single_file_grep(
                bytes,
                &label,
                &grep_payload,
            ) {
                Ok(window) => window,
                Err(error) => return Ok(error_segment(uri, error)),
            };
            let meta = window.segment_meta(uri, effective_mode == "files_with_matches");
            Ok(ReadSegment::text(window.body, meta))
        }
        ReadProjection::None => {
            if let Some(mime_type) = get_image_mime_type(path) {
                let data =
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes);
                let mut segment = ReadSegment::text(
                    String::new(),
                    SegmentMeta::new(
                        uri,
                        SegmentKind::Image,
                        NaturalUnit::Line,
                        cairn_common::read::BodyFormat::Image,
                    ),
                );
                segment.images.push(ImageBlock::inline(mime_type, data));
                Ok(segment)
            } else if let Some(summary) = render_mat_file_summary(path, bytes) {
                let body =
                    summary.map_err(|error| format!("Failed to render MAT file: {error}"))?;
                Ok(ReadSegment::text(
                    body,
                    SegmentMeta::new(
                        uri,
                        SegmentKind::File,
                        NaturalUnit::Line,
                        file_body_format(path),
                    ),
                ))
            } else {
                let response = render_text_from_bytes(bytes, offset, limit, char_offset)
                    .map_err(|error| format!("Failed to render archived read: {error}"))?;
                let mut meta = SegmentMeta::new(
                    uri,
                    SegmentKind::File,
                    NaturalUnit::Line,
                    file_body_format(path),
                );
                meta.total_units = Some(response.total_lines);
                meta.shown_units = response.shown_lines;
                meta.offset = response.offset;
                meta.limit = response.limit;
                meta.char_continuation = char_offset.is_some();
                Ok(ReadSegment {
                    body: response.content,
                    affordance: None,
                    images: Vec::new(),
                    history: None,
                    meta,
                })
            }
        }
    }
}

fn render_symbol_segment(
    uri: String,
    path: &str,
    branch: Option<&str>,
    bytes: &[u8],
    name: &str,
) -> ReadSegment {
    use cairn_core::symbols::{engine::lang_for_path, nav::declarations_in};
    let file = std::path::Path::new(path);
    let src = std::str::from_utf8(bytes)
        .ok()
        .filter(|src| !src.contains('\0'));
    let lookup = src
        .zip(lang_for_path(file))
        .and_then(|(src, lang)| declarations_in(src, lang, name).map(|lookup| (src, lookup)));
    let Some((src, lookup)) = lookup else {
        return error_segment(
            uri,
            format!("?symbol= does not support this file type: {path}"),
        );
    };
    let identity = format!("file:{path}");
    match lookup.matches.as_slice() {
        [] => {
            let names = if lookup.outline_names.is_empty() {
                "none".into()
            } else {
                lookup.outline_names.join(", ")
            };
            error_segment(
                uri,
                format!("Symbol '{name}' not found in {path}. Top-level outline symbols: {names}"),
            )
        }
        [declaration] => {
            let offset = declaration.start_line;
            let limit = declaration.end_line - offset;
            let body = src[declaration.byte_range.clone()]
                .lines()
                .enumerate()
                .map(|(index, line)| format!("{}:{line}", offset + index + 1))
                .collect::<Vec<_>>()
                .join("\n");
            let mut meta = SegmentMeta::new(
                uri,
                SegmentKind::File,
                NaturalUnit::Line,
                file_body_format(file),
            );
            meta.offset = offset;
            meta.shown_units = limit;
            meta.limit = Some(limit);
            meta.continue_at = file_window_address(&identity, branch, offset, limit);
            ReadSegment::text(body, meta)
        }
        matches => {
            let mut body = format!("Symbol '{name}' matches multiple declarations in {path}:");
            for declaration in matches {
                use std::fmt::Write;
                let offset = declaration.start_line;
                let end = declaration.end_line;
                let _ = write!(
                    body,
                    "\n- {} — {} (lines {}–{end})",
                    declaration.qualified_name,
                    declaration.signature,
                    offset + 1
                );
                if let Some(address) = file_window_address(&identity, branch, offset, end - offset)
                {
                    let _ = write!(body, ": `{address}`");
                }
            }
            let mut meta = SegmentMeta::new(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(matches.len());
            ReadSegment::text(body, meta)
        }
    }
}

fn file_window_address(
    identity: &str,
    branch: Option<&str>,
    offset: usize,
    limit: usize,
) -> Option<String> {
    file_address(
        identity,
        branch,
        [("offset", offset.to_string()), ("limit", limit.to_string())],
    )
}

fn file_address<const N: usize>(
    identity: &str,
    branch: Option<&str>,
    fields: [(&str, String); N],
) -> Option<String> {
    if identity.contains('?') {
        return None;
    }
    let params: Vec<_> = branch
        .into_iter()
        .map(|value| ("branch", value.to_string()))
        .chain(fields)
        .map(|(key, value)| QueryParam {
            key: key.into(),
            value,
        })
        .collect();
    let query = cairn_common::query::encode_query_params(&params);
    Some(format!("{identity}?{}", query.replace("%3A", ":")))
}

pub(super) fn missing_hash_hint(target: &str) -> Option<String> {
    let split = split_target_query(target).ok()?;
    let (identity, fragment) = split.identity.rsplit_once('#')?;
    if identity == "file:" || fragment.is_empty() || fragment.contains(['/', '\\']) {
        return None;
    }
    let branch = find_query_value(&split.params, "branch");
    let line = |value: &str| {
        value
            .strip_prefix('L')?
            .parse::<usize>()
            .ok()
            .filter(|&line| line > 0)
    };
    let range = fragment
        .split_once('-')
        .and_then(|(start, end)| Some((line(start)?, line(end)?)))
        .or_else(|| line(fragment).map(|line| (line, line)));
    let address = if let Some((start, end)) = range {
        file_window_address(identity, branch, start - 1, end.checked_sub(start)? + 1)
    } else {
        file_address(identity, branch, [("symbol", fragment.into())])
    }?;
    Some(format!("\nUse `{address}` to address a declaration or a line range rather than a literal '#' filename."))
}

fn parse_file_projection(
    params: &[QueryParam],
    payload: &ReadFilePayload,
) -> Result<FileProjection, String> {
    if let Some(name) = find_query_value(params, "symbol") {
        if let Some(conflict) = params
            .iter()
            .find(|param| !file_read_accepted_keys(params).contains(&param.key.as_str()))
        {
            return Err(format!(
                "Cannot combine ?symbol= with '{}'; use only symbol and optional branch. A literal `&` immediately before a query-key name in grep must be written `%26`.",
                conflict.key
            ));
        }
        if payload.offset.is_some() || payload.limit.is_some() || payload.issue_history.is_some() {
            return Err("Cannot combine ?symbol= with offset, limit, or issue_history".into());
        }
        if name.trim().is_empty() {
            return Err(
                "Empty 'symbol' value; provide a declaration name, e.g. symbol=Client.fetch".into(),
            );
        }
    }
    let query_issue_history = parse_issue_history_query(find_query_value(params, "issue_history"))?;
    let query_offset = parse_optional_i64(find_query_value(params, "offset"), "offset")?;
    let query_limit = parse_optional_usize(find_query_value(params, "limit"), "limit")?;
    let grep = find_query_value(params, "grep");
    let glob = find_query_value(params, "glob");
    let ast = find_query_value(params, "ast");
    let outline = cairn_common::query::parse_flag(find_query_value(params, "outline"), "outline")?
        .unwrap_or(false);
    let annotations_suppressed = find_query_value(params, "annotations") == Some("none");
    let branch = find_query_value(params, "branch")
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned);
    if find_query_value(params, "branch") == Some("") {
        return Err(
            "Empty 'branch' value; provide a bookmark, commit/change id, or node URI".to_string(),
        );
    }

    if find_query_value(params, "search").is_some() {
        return Err(
            "'search' is not a file read key; filter this file with grep=, or call search to look across files and Cairn's records"
                .to_string(),
        );
    }
    if find_query_value(params, "path").is_some() {
        return Err("Query parameter 'path' is not supported on read targets; use the read path itself as the identity target".to_string());
    }

    let issue_history = payload.issue_history.clone().or(query_issue_history);
    let offset = payload.offset.or(query_offset);
    let limit = payload.limit.or(query_limit);

    // WHY: reported before the grep-plus-offset/limit conflict, because "omit
    // grep" is the actionable fix when there is no pattern.
    if grep == Some("") {
        return Err(
            "Empty 'grep' pattern; omit 'grep' for a plain read or provide a search pattern"
                .to_string(),
        );
    }
    // WHY: offset/limit arrive in the query string from direct callers or in
    // the payload where cairn-cmd peels them off; both fold into the locals.
    let allowed_keys = file_read_accepted_keys(params);

    if let Some(unsupported) = params.iter().find(|param| {
        !allowed_keys.contains(&param.key.as_str()) && !(param.key == "outline" && !outline)
    }) {
        return Err(format!(
            "Unsupported query parameter '{}' for filesystem read target (a literal `&` \
             immediately before a query-key name, as in a grep pattern, must be written `%26`)",
            unsupported.key
        ));
    }

    let projection = if let Some(name) = find_query_value(params, "symbol") {
        ReadProjection::Symbol(name.trim().to_string())
    } else if let Some(pattern) = grep {
        let mut payload = crate::handlers::search::build_grep_payload(
            params,
            pattern.to_string(),
            glob.map(|value| value.to_string()),
            find_query_value(params, "type").map(|value| value.to_string()),
            find_query_value(params, "output_mode").map(|value| value.to_string()),
            None,
            limit
                .filter(|_| offset.is_none())
                .and_then(|value| u32::try_from(value).ok()),
        )?;
        payload.line_window = offset.map(|offset| (offset, limit));
        ReadProjection::Grep(payload)
    } else if let Some(pattern) = ast {
        if pattern.is_empty() {
            return Err(
                "Empty 'ast' pattern; provide a structural pattern, e.g. ast=$RECV.unwrap()"
                    .to_string(),
            );
        }
        ReadProjection::Ast {
            pattern: pattern.to_string(),
            glob: glob.map(|value| value.to_string()),
        }
    } else if outline {
        ReadProjection::Outline {
            glob: glob.map(|value| value.to_string()),
        }
    } else if let Some(pattern) = glob {
        let output_mode = find_query_value(params, "output_mode").map(|value| value.to_string());
        if let Some(mode) = output_mode.as_deref() {
            if !matches!(mode, "files_with_matches" | "content" | "count") {
                return Err(format!(
                    "Invalid output_mode '{}'. Must be 'content', 'files_with_matches', or 'count'.",
                    mode
                ));
            }
        }
        ReadProjection::Glob {
            pattern: pattern.to_string(),
            offset,
            limit,
            output_mode,
        }
    } else {
        ReadProjection::None
    };

    Ok((
        projection,
        issue_history,
        offset,
        limit,
        annotations_suppressed,
        branch,
    ))
}

async fn run_glob_projection(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    shape: GlobShape<'_>,
) -> Result<GlobProjection, String> {
    let GlobShape {
        offset,
        limit,
        output_mode,
        elide_over,
    } = shape;
    use crate::handlers::search::{glob_matched_paths, glob_no_matches_body, glob_timeout_warning};

    let matches = glob_matched_paths(orch, request).await?;

    if matches.paths.is_empty() {
        let mut body = glob_no_matches_body(&matches.pattern, matches.search_dir.display());
        if matches.timed_out {
            body.push_str(&glob_timeout_warning());
        }
        return Ok(GlobProjection {
            body,
            files: 0,
            paths: Vec::new(),
            timed_out: matches.timed_out,
            notice: matches.walk.notice(),
        });
    }

    let start = resolve_offset(offset, matches.paths.len());
    let window: Vec<&std::path::PathBuf> = matches
        .paths
        .iter()
        .skip(start)
        .take(limit.unwrap_or(usize::MAX))
        .collect();

    let mut body = match output_mode.unwrap_or("files_with_matches") {
        "files_with_matches" => window
            .iter()
            .map(|rel| rel.display().to_string())
            .collect::<Vec<_>>()
            .join("\n"),
        "count" => window
            .iter()
            .map(|rel| format!("{}:1", rel.display()))
            .collect::<Vec<_>>()
            .join("\n"),
        "content" => window
            .iter()
            .map(|rel| {
                let body = read_glob_content_file(
                    &matches.walk,
                    &matches.search_dir.join(rel),
                    elide_over,
                );
                format!("=== {} ===\n{}", rel.display(), body)
            })
            .collect::<Vec<_>>()
            .join("\n\n"),
        other => return Err(invalid_glob_output_mode(other)),
    };
    if matches.timed_out {
        body.push_str(&glob_timeout_warning());
    }

    Ok(GlobProjection {
        body,
        files: window.len(),
        timed_out: matches.timed_out,
        notice: matches.walk.notice(),
        paths: matches
            .paths
            .iter()
            .map(|path| path.display().to_string())
            .collect(),
    })
}

fn read_glob_content_file(
    walk: &HostWalk,
    path: &std::path::Path,
    elide_over: Option<u64>,
) -> String {
    match std::fs::metadata(path) {
        Ok(meta) if elide_over.is_some_and(|limit| meta.len() > limit) => {
            large_file_note(meta.len())
        }
        Ok(_) => match walk.open(path).and_then(std::io::read_to_string) {
            Ok(content) => content,
            Err(error) => format!("(failed to read: {})", error),
        },
        Err(error) => format!("(failed to stat: {})", error),
    }
}

pub async fn handle_read_file(orch: &Orchestrator, request: &McpCallbackRequest) -> String {
    let payload: ReadFilePayload = match crate::handlers::parse_payload(request) {
        Ok(payload) => payload,
        Err(error) => return error,
    };

    let split = match split_target_query(&payload.path) {
        Ok(split) => split,
        Err(error) => return format!("Invalid read target: {error}"),
    };

    if split.identity.starts_with("cairn://") {
        let resource = match classify_uri(&split.identity) {
            Ok(resource) => resource,
            Err(refusal) => {
                return crate::handlers::resources::unparsed_uri_refusal(&split.identity, &refusal)
            }
        };
        let resource_request = McpCallbackRequest {
            answer_bound_ms: None,
            thread_id: None,
            cwd: request.cwd.clone(),
            run_id: request.run_id.clone(),
            tool: request.tool.clone(),
            payload: serde_json::json!({ "uri": payload.path }),
            tool_use_id: request.tool_use_id.clone(),
            origin: request.origin.clone(),
            callback_id: request.callback_id.clone(),
        };
        return match &resource {
            CairnResource::NodeTerminal { .. } | CairnResource::ProjectTerminal { .. } => {
                crate::handlers::resources::handle_read_resource(orch, &resource_request).await
            }
            _ => {
                crate::handlers::issue_resources::handle_read_issue_resource(
                    orch,
                    &resource_request,
                )
                .await
            }
        };
    }

    if !split.identity.starts_with("file:") {
        return invalid_target_error(&split.identity);
    }

    match produce_file_segment(orch, request, &payload).await {
        Produced::Segment(segment) => {
            let meter = request
                .run_id
                .as_deref()
                .map(|run_id| {
                    cairn_core::token_meters::meter_for_process(&orch.process_state, run_id)
                })
                .unwrap_or(&cairn_core::token_meters::CLAUDE_TOKEN_METER);
            let structure = crate::handlers::read::view::context_structure_bytes(
                std::slice::from_ref(&segment),
                meter,
            );
            let framing = cairn_core::internal::callback::final_delivery::claim_final_reminders(
                orch,
                structure,
                !segment.images.is_empty(),
            )
            .await;
            let byte_ceiling = cairn_core::internal::backends::tool_result_delivery_bytes_for_run(
                orch,
                request.run_id.as_deref(),
            )
            .saturating_sub(framing);
            crate::handlers::read::view::render_segment_bounded(segment, meter, byte_ceiling).text
        }
        Produced::Suspended(message)
        | Produced::Declined(message)
        | Produced::Effectful(message) => message,
    }
}

pub(crate) async fn produce_file_segment(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ReadFilePayload,
) -> Produced {
    produce_file_segment_unless_tree(orch, request, payload, super::FenceAsk::Ask, None).await
}

pub(super) struct RawFileCapture {
    pub max_bytes: usize,
    pub file: Option<(String, String)>,
}

pub(crate) async fn produce_file_segment_unless_tree(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ReadFilePayload,
    fence_ask: super::FenceAsk,
    tree: Option<&mut bool>,
) -> Produced {
    produce_file_segment_capturing(orch, request, payload, fence_ask, tree, None).await
}

pub(super) async fn produce_file_segment_capturing(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    payload: &ReadFilePayload,
    fence_ask: super::FenceAsk,
    tree: Option<&mut bool>,
    raw: Option<&mut RawFileCapture>,
) -> Produced {
    let uri = payload.path.clone();
    use crate::benchmark_containment as policy;
    if policy::configured() == policy::Mode::Project
        && !policy::configured_root(&request.cwd)
            .is_some_and(|root| policy::read_allowed(&root, &uri))
    {
        return Produced::Segment(error_segment(uri, policy::REFUSAL.to_string()));
    }
    let split = match split_target_query(&payload.path) {
        Ok(split) => split,
        Err(error) => {
            return Produced::Segment(error_segment(uri, format!("Invalid read target: {error}")))
        }
    };

    let (projection, issue_history, offset, limit, _annotations_suppressed, branch) =
        match parse_file_projection(&split.params, payload) {
            Ok(parsed) => parsed,
            Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
        };
    if issue_history.is_some() {
        if let Ok((run, _)) =
            cairn_core_base::run_context::lookup_run_routed(&orch.db, request).await
        {
            if run.thread_id.is_some() {
                return Produced::Segment(error_segment(
                    uri,
                    "issue_history applies only to issue-owned jobs; this run is thread-owned and has no issue history".to_string(),
                ));
            }
        }
    }
    let char_offset = match parse_optional_usize(
        find_query_value(&split.params, "char_offset"),
        "char_offset",
    ) {
        Ok(value) => value,
        Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
    };

    let raw = raw.filter(|_| split.params.iter().all(|param| param.key == "branch"));
    let query = FileQuery {
        uri,
        identity: split.identity,
        projection,
        issue_history,
        offset,
        limit,
        branch,
        char_offset,
        search: None,
        stop_at_tree: tree.is_some(),
    };
    let mut found = None;
    let produced = cairn_platform::stack::off_frame(|| {
        produce_file_query_capturing(orch, request, query, fence_ask, &mut found, raw)
    })
    .await;
    if let Some(tree) = tree {
        *tree = found.is_some_and(|found| found.stopped);
    }
    produced
}

pub(crate) async fn produce_file_query(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    query: FileQuery,
    fence_ask: super::FenceAsk,
    found: &mut Option<TreeFound>,
) -> Produced {
    produce_file_query_capturing(orch, request, query, fence_ask, found, None).await
}

async fn produce_file_query_capturing(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
    query: FileQuery,
    fence_ask: super::FenceAsk,
    found: &mut Option<TreeFound>,
    raw: Option<&mut RawFileCapture>,
) -> Produced {
    let FileQuery {
        uri,
        identity,
        projection,
        issue_history,
        offset,
        limit,
        branch,
        char_offset,
        search,
        stop_at_tree,
    } = query;
    let label = search.as_ref().map(|search| &search.label);
    use crate::benchmark_containment as policy;
    let worktree = std::path::Path::new(&request.cwd);
    let guard = read_guard(&orch.config_dir);
    let mut skipped: Option<&'static str> = None;

    if let Ok(full) =
        cairn_core_base::git::file_targets::resolve_file_path_lenient(worktree, &identity)
    {
        // WHY: the operator credential is refused, never prompted, independently
        // of the read denylist: a denied read raises a crossing an agent may
        // approve through its own `permissions` resource, so a prompt would be
        // one self-approval from disclosing the credential.
        if let Some(refusal) = guard.refusal(&full) {
            return Produced::Segment(error_segment(uri, refusal.to_string()));
        }
        if cairn_core_base::git::file_targets::target_crosses_logical_root(&identity)
            .unwrap_or(true)
            && cairn_common::paths::path_within_any(&full, &orch.sandbox_deny_read())
        {
            use cairn_core::internal::authorization::fence;
            match fence::resolve_run_fence(orch, request).await {
                fence::RunFenceResolution::Resolved(run_id, fence_mode) => {
                    if fence_ask != super::FenceAsk::Ask {
                        let grantee = cairn_core::internal::authorization::containment_grants::Grantee::for_call(
                            orch, &run_id, request,
                        )
                        .await;
                        if fence::decide_without_asking(
                            orch,
                            fence_mode,
                            &fence::Crossing::read_denied(&full),
                            &grantee,
                        )
                        .is_none()
                        {
                            return Produced::Declined(format!(
                                "reading {} would need a fence permission",
                                full.display()
                            ));
                        }
                    }
                    match fence::raise_fence(
                        orch,
                        &run_id,
                        fence_mode,
                        request,
                        fence::Crossing::read_denied(&full),
                    )
                    .await
                    {
                        fence::FenceDecision::Allow => {}
                        fence::FenceDecision::Deny(msg) => {
                            return Produced::Segment(error_segment(uri, msg))
                        }
                        fence::FenceDecision::Unavailable(msg) => {
                            return Produced::Segment(error_segment(uri, msg))
                        }
                        fence::FenceDecision::Suspended => {
                            return Produced::Suspended(
                                "Read suspended pending logical namespace approval; resume will \
                             continue once it is answered."
                                    .to_string(),
                            );
                        }
                    }
                }
                fence::RunFenceResolution::Unavailable(error) => {
                    return Produced::Segment(error_segment(uri, error));
                }
                fence::RunFenceResolution::Ambient => {
                    return Produced::Segment(error_segment(
                        uri,
                        "Refused: this path is denied to agents, and a request that speaks for \
                         no run has no fence to approve the crossing"
                            .to_string(),
                    ));
                }
            }
        }
    }

    let logical_target = cairn_core_base::git::file_targets::resolve_logical_file_target(&identity);
    let logical_project_target = logical_target.is_ok()
        && cairn_core_base::run_context::lookup_run_routed(&orch.db, request)
            .await
            .is_ok();
    if policy::configured() == policy::Mode::Project && !logical_project_target {
        return Produced::Segment(error_segment(uri, policy::REFUSAL.to_string()));
    }
    let resolved_target = match if branch.is_some() || logical_project_target {
        logical_target
    } else {
        validate_read_path(worktree, &identity)
    } {
        Ok(target) => target,
        Err(error) => {
            return Produced::Segment(error_segment(uri, format!("Invalid file target: {error}")))
        }
    };

    let mut revision_label = None;
    let branch_context = if branch.is_some() || logical_project_target {
        let repo_path = match branch_repo_path(&resolved_target.relative_path) {
            Ok(path) => path.to_string(),
            Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
        };
        let resolution = match if let Some(branch) = branch.as_deref() {
            cairn_core::internal::runs::branch::resolve_for_read(orch, request, branch).await
        } else {
            cairn_core::internal::runs::branch::resolve_current_for_read(orch, request).await
        } {
            Ok(resolution) => resolution,
            Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
        };
        if policy::configured() == policy::Mode::Project
            && !policy::branch_roots_allowed(&orch.config_dir, &request.cwd, &resolution)
        {
            return Produced::Segment(error_segment(uri, policy::REFUSAL.to_string()));
        }
        if branch.is_some() {
            revision_label = Some(
                cairn_core::internal::orchestrator::base_branch_sync::revision_label(
                    orch,
                    &resolution.project_id,
                    &resolution.rev,
                    &resolution.default_branch,
                    &resolution.repository_path,
                    &resolution.commit_id,
                )
                .await,
            );
        }
        let repository_path = resolution.object_repository_path;
        let service = match super::object_read::ObjectReadService::for_request(
            repository_path.clone(),
            resolution.commit_id,
            repo_path.clone(),
            request,
        ) {
            Ok(service) => service,
            Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
        };
        Some(BranchReadContext {
            service,
            repo_path,
            project_id: resolution.project_id,
            repository_path,
            default_commit_id: resolution.default_commit_id,
        })
    } else {
        None
    };
    let file_format = file_body_format(std::path::Path::new(&resolved_target.full_path));
    let segment_meta = |uri: String, kind: SegmentKind, unit: NaturalUnit, format| {
        let mut meta = SegmentMeta::new(uri, kind, unit, format);
        meta.revision = revision_label.clone();
        meta
    };

    if stop_at_tree
        && matches!(
            projection,
            ReadProjection::Grep(_) | ReadProjection::Ast { .. } | ReadProjection::Glob { .. }
        )
    {
        let is_tree = match branch_context.as_ref() {
            Some(context) => {
                matches!(
                    classify_branch_grep_target(context),
                    Ok(BranchGrepTarget::Tree)
                )
            }
            None => resolved_target.full_path.is_dir(),
        };
        if is_tree {
            *found = Some(TreeFound {
                stopped: true,
                ..TreeFound::default()
            });
            return Produced::Segment(error_segment(uri, "this looks across files"));
        }
    }

    match projection {
        ReadProjection::Glob {
            pattern,
            offset,
            limit,
            output_mode,
        } => {
            let shape = GlobShape {
                offset,
                limit,
                output_mode: output_mode.as_deref(),
                elide_over: glob_elision_for(request),
            };
            let projection = if let Some(context) = branch_context.as_ref() {
                overlay_entries(orch.project_overlays(), context).and_then(|files| {
                    run_overlay_glob_projection(
                        files,
                        context.service.prefix(),
                        &pattern,
                        shape,
                        |entries| load_overlay_entries(orch.project_overlays(), context, entries),
                    )
                })
            } else {
                let glob_request = McpCallbackRequest {
                    answer_bound_ms: None,
                    thread_id: None,
                    cwd: request.cwd.clone(),
                    run_id: request.run_id.clone(),
                    tool: "read".to_string(),
                    payload: serde_json::json!({
                        "pattern": pattern,
                        "path": resolved_target.full_path,
                    }),
                    tool_use_id: request.tool_use_id.clone(),
                    origin: None,
                    callback_id: request.callback_id.clone(),
                };
                run_glob_projection(orch, &glob_request, shape).await
            };
            let projection = match projection {
                Ok(projection) => projection,
                Err(error) => return Produced::Segment(error_segment(uri, error)),
            };
            if search.is_some() && projection.timed_out {
                return Produced::Segment(error_segment(
                    uri,
                    "The search timed out before it had seen every file, so it cannot say what is there. Narrow `path` or `glob`.",
                ));
            }
            *found = Some(TreeFound::at(
                branch_context.as_ref(),
                projection.paths.len(),
                projection
                    .paths
                    .into_iter()
                    .map(|path| {
                        (
                            label.map_or_else(|| path.clone(), |label| label.join(&path)),
                            None,
                        )
                    })
                    .collect(),
            ));
            let mut meta = segment_meta(
                uri,
                SegmentKind::Glob,
                NaturalUnit::File,
                cairn_common::read::BodyFormat::Text,
            );
            if output_mode.as_deref().unwrap_or("files_with_matches") == "files_with_matches" {
                meta.file_count = Some(projection.files);
            }
            meta.notes.extend(projection.notice.map(str::to_string));
            Produced::Segment(ReadSegment::text(projection.body, meta))
        }
        ReadProjection::Grep(grep_payload) => {
            let mut grep_payload = grep_payload.for_reader(request);
            let full_path = &resolved_target.full_path;
            let branch_target = if let Some(context) = branch_context.as_ref() {
                match classify_branch_grep_target(context) {
                    Ok(target) => Some(target),
                    Err(error) => return Produced::Segment(error_segment(uri, error)),
                }
            } else {
                None
            };
            let (single_file, effective_mode) =
                resolve_grep_target_mode(branch_target, full_path, &grep_payload);
            grep_payload.output_mode = Some(effective_mode.clone());
            let window_note = grep_payload.line_window.map(|(offset, limit)| {
                if single_file {
                    cairn_common::query::windowed_grep_adjustment(offset, limit)
                } else {
                    grep_payload.line_window = None;
                    if grep_payload.head_limit.is_none() {
                        grep_payload.head_limit = limit.and_then(|limit| u32::try_from(limit).ok());
                    }
                    cairn_common::adjustment::Adjustment::new(
                        "?offset",
                        "beside grep on a directory or glob",
                        match limit {
                            Some(limit) => format!("ignored; every line searched, at most {limit} matches shown"),
                            None => "ignored; every line searched".to_string(),
                        },
                        "a line window belongs to one file, so a tree grep searches each file whole",
                    )
                }
            });

            let rendered = if let Some(context) = branch_context.as_ref() {
                if single_file {
                    let bytes = match classify_branch_direct_read(context) {
                        Ok(Ok(bytes)) => Ok(bytes),
                        Ok(Err(plan)) => read_ignored_materialization(orch, request, plan).await,
                        Err(error) => Err(error),
                    };
                    let text = bytes.and_then(|bytes| {
                        crate::handlers::pdf::file_text_bytes(full_path, &bytes)
                            .map(|text| text.into_owned())
                    });
                    match text {
                        Ok(bytes) => {
                            let label = label.map(|label| label.whole()).unwrap_or_else(|| {
                                full_path
                                    .file_name()
                                    .map(|name| name.to_string_lossy().into_owned())
                                    .unwrap_or_default()
                            });
                            crate::handlers::search::render_single_file_grep(
                                &bytes,
                                &label,
                                &grep_payload,
                            )
                        }
                        Err(error) => {
                            return Produced::Segment(error_segment(uri, error.to_string()))
                        }
                    }
                } else {
                    overlay_entries(orch.project_overlays(), context).and_then(|entries| {
                        crate::handlers::search::render_tree_grep_loading(
                            entries,
                            |entry| entry.path.as_str(),
                            &grep_payload,
                            |entries| {
                                let mut files = load_overlay_entries(
                                    orch.project_overlays(),
                                    context,
                                    entries,
                                )?;
                                if let Some(label) = label {
                                    for (path, _) in &mut files {
                                        *path = label.join(path);
                                    }
                                }
                                Ok(files)
                            },
                        )
                    })
                }
            } else if single_file {
                let text = guard
                    .read(full_path)
                    .map_err(|error| format!("Failed to read file: {error}"))
                    .and_then(|bytes| {
                        crate::handlers::pdf::file_text_bytes(full_path, &bytes)
                            .map(|text| text.into_owned())
                    });
                match text {
                    Ok(bytes) => {
                        let label = label.map(|label| label.whole()).unwrap_or_else(|| {
                            full_path
                                .file_name()
                                .map(|name| name.to_string_lossy().into_owned())
                                .unwrap_or_default()
                        });
                        crate::handlers::search::render_single_file_grep(
                            &bytes,
                            &label,
                            &grep_payload,
                        )
                    }
                    Err(error) => return Produced::Segment(error_segment(uri, error)),
                }
            } else {
                grep_payload.path = Some(full_path.display().to_string());
                crate::handlers::search::handle_grep(orch, &request.cwd, grep_payload, label)
                    .await
                    .map(|(window, notice)| {
                        skipped = notice;
                        window
                    })
            };
            let window = match rendered {
                Ok(window) => window,
                Err(error) => return Produced::Segment(error_segment(uri, error)),
            };
            *found = Some(TreeFound::at(
                branch_context.as_ref(),
                window.file_count,
                at_lines(&window.hits),
            ));
            let mut meta =
                window.segment_meta(uri, !single_file || effective_mode == "files_with_matches");
            meta.revision = revision_label.clone();
            meta.adjustments
                .extend(window_note.map(|note| note.to_string()));
            meta.notes.extend(skipped.map(str::to_string));
            Produced::Segment(ReadSegment::text(window.body, meta))
        }
        ReadProjection::Ast { pattern, glob } => {
            let overlays = orch.project_overlays().clone();
            let root = worktree.to_path_buf();
            let target = resolved_target.full_path.clone();
            let project_search = search.is_some();
            let deny_read = orch.sandbox_deny_read();
            let result = tokio::task::spawn_blocking(move || {
                let mut notice = None;
                let result = if let Some(context) = branch_context.as_ref() {
                    run_object_ast(&context.service, &context.repo_path, &pattern, || {
                        cairn_core::symbols::search::search_loaded_entries(
                            overlay_entries(&overlays, context)?,
                            &pattern,
                            glob.as_deref(),
                            |entry| entry.path.as_str(),
                            |entries| load_overlay_entries(&overlays, context, entries),
                        )
                    })
                } else {
                    let is_directory = target.is_dir();
                    let root = if project_search && is_directory {
                        &target
                    } else {
                        &root
                    };
                    HostWalk::begin(guard, deny_read, &target).map(|walk| {
                        let rendered = cairn_core::symbols::search::search(
                            root,
                            &target,
                            &pattern,
                            glob.as_deref(),
                            &walk,
                        );
                        notice = walk.notice();
                        (rendered, is_directory)
                    })
                };
                (result, branch_context, notice)
            })
            .await;
            let ((rendered, is_directory), branch_context) = match result {
                Ok((Ok(value), context, notice)) => {
                    skipped = notice;
                    (value, context)
                }
                Ok((Err(error), _, _)) => return Produced::Segment(error_segment(uri, error)),
                Err(error) => {
                    return Produced::Segment(error_segment(
                        uri,
                        format!("structural search task failed: {error}"),
                    ))
                }
            };
            if let Some(search) = &search {
                if rendered.did_not_run() {
                    return Produced::Segment(error_segment(uri, rendered.body));
                }
                let mut lines = rendered.lines;
                for line in &mut lines {
                    line.path = if is_directory {
                        search.label.join(&line.path)
                    } else {
                        search.label.whole()
                    };
                }
                let window = match crate::handlers::search::window_matches(
                    lines,
                    rendered.body,
                    search.offset,
                    search.limit,
                ) {
                    Ok(window) => window,
                    Err(error) => return Produced::Segment(error_segment(uri, error)),
                };
                *found = Some(TreeFound::at(
                    branch_context.as_ref(),
                    window.file_count,
                    at_lines(&window.hits),
                ));
                let mut meta = window.segment_meta(uri, true);
                meta.revision = revision_label.clone();
                meta.notes.extend(skipped.map(str::to_string));
                return Produced::Segment(ReadSegment::text(window.body, meta));
            }
            let mut meta = segment_meta(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(rendered.matches);
            if is_directory {
                meta.file_count = Some(rendered.files);
            }
            meta.notes.extend(skipped.map(str::to_string));
            Produced::Segment(ReadSegment::text(rendered.body, meta))
        }
        ReadProjection::Outline { glob } => {
            let (rendered, is_directory) = if let Some(context) = branch_context.as_ref() {
                let result = if context.service.entries().is_ok() {
                    overlay_outline_files(orch.project_overlays(), context, glob.as_deref()).map(
                        |files| {
                            let texts = files
                                .into_iter()
                                .filter_map(|(path, bytes)| {
                                    String::from_utf8(bytes).ok().map(|text| (path, text))
                                })
                                .collect::<Vec<_>>();
                            (
                                cairn_core::symbols::outline::outline_texts(&texts, None),
                                true,
                            )
                        },
                    )
                } else {
                    run_object_outline(&context.service, &context.repo_path, glob.as_deref())
                };
                match result {
                    Ok(value) => value,
                    Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
                }
            } else {
                let target = &resolved_target.full_path;
                let walk = match HostWalk::begin(guard, orch.sandbox_deny_read(), target) {
                    Ok(walk) => walk,
                    Err(error) => return Produced::Segment(error_segment(uri, error)),
                };
                let rendered =
                    cairn_core::symbols::outline::outline(worktree, target, glob.as_deref(), &walk);
                skipped = walk.notice();
                (rendered, target.is_dir())
            };
            let mut meta = segment_meta(
                uri,
                SegmentKind::Grep,
                NaturalUnit::Match,
                cairn_common::read::BodyFormat::Matches,
            );
            meta.match_count = Some(rendered.matches);
            if is_directory {
                meta.file_count = Some(rendered.files);
            }
            meta.notes.extend(skipped.map(str::to_string));
            Produced::Segment(ReadSegment::text(rendered.body, meta))
        }
        projection @ (ReadProjection::None | ReadProjection::Symbol(_)) => {
            let full_path = &resolved_target.full_path;
            let symbol = match &projection {
                ReadProjection::Symbol(name) => Some(name.as_str()),
                _ => None,
            };
            let branch_kind = if let Some(context) = branch_context.as_ref() {
                match object_target_kind(
                    &context.service,
                    context.service.commit_id(),
                    &context.repo_path,
                ) {
                    Ok(kind) => Some(kind),
                    Err(_)
                        if context
                            .service
                            .is_ignored_path(&context.repo_path)
                            .unwrap_or(false) =>
                    {
                        None
                    }
                    Err(error) => return Produced::Segment(error_segment(uri, error.to_string())),
                }
            } else {
                None
            };

            if branch_kind
                .map(|kind| kind == BranchTargetKind::Directory)
                .unwrap_or_else(|| full_path.is_dir())
            {
                if symbol.is_some() {
                    return Produced::Segment(error_segment(
                        uri,
                        "?symbol= requires a single file, not a directory",
                    ));
                }
                let body = if let Some(context) = branch_context.as_ref() {
                    match context.service.listing() {
                        Ok(entries) => format_virtual_directory_listing(full_path, entries),
                        Err(error) => {
                            return Produced::Segment(error_segment(uri, error.to_string()))
                        }
                    }
                } else {
                    format_directory_listing(full_path)
                };
                return Produced::Segment(ReadSegment::text(
                    body,
                    segment_meta(
                        uri,
                        SegmentKind::Directory,
                        NaturalUnit::Line,
                        cairn_common::read::BodyFormat::Text,
                    ),
                ));
            }

            if let Some(mime_type) = get_image_mime_type(full_path).filter(|_| symbol.is_none()) {
                let bytes = if let Some(context) = branch_context.as_ref() {
                    match resolve_branch_direct_read(
                        orch,
                        request,
                        classify_branch_direct_read(context),
                    )
                    .await
                    {
                        Ok(bytes) => bytes,
                        Err(error) => return Produced::Segment(error_segment(uri, error)),
                    }
                } else {
                    match guard.read(full_path) {
                        Ok(bytes) => bytes,
                        Err(error) => {
                            return Produced::Segment(error_segment(
                                uri,
                                format!("Failed to read file: {error}"),
                            ))
                        }
                    }
                };
                let data =
                    base64::Engine::encode(&base64::engine::general_purpose::STANDARD, &bytes);
                let mut segment = ReadSegment::text(
                    String::new(),
                    segment_meta(
                        uri,
                        SegmentKind::Image,
                        NaturalUnit::Line,
                        cairn_common::read::BodyFormat::Image,
                    ),
                );
                segment.images.push(ImageBlock::inline(mime_type, data));
                return Produced::Segment(segment);
            }

            let bytes = if let Some(context) = branch_context.as_ref() {
                match resolve_branch_direct_read(
                    orch,
                    request,
                    classify_branch_direct_read(context),
                )
                .await
                {
                    Ok(bytes) => bytes,
                    Err(error) => return Produced::Segment(error_segment(uri, error)),
                }
            } else {
                match guard.read(full_path) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return Produced::Segment(error_segment(
                            uri,
                            format!("Failed to read file: {error}"),
                        ))
                    }
                }
            };
            if let Some(name) = symbol {
                let path = identity.strip_prefix("file:").unwrap_or(&identity);
                let mut segment = render_symbol_segment(uri, path, branch.as_deref(), &bytes, name);
                segment.meta.revision = revision_label;
                return Produced::Segment(segment);
            }
            let text_bytes = match crate::handlers::pdf::file_text_bytes(full_path, &bytes) {
                Ok(text) => text,
                Err(error) => return Produced::Segment(error_segment(uri, error)),
            };
            if let Some(summary) = render_mat_file_summary(full_path, &text_bytes) {
                return match summary {
                    Ok(body) => Produced::Segment(ReadSegment::text(
                        body,
                        segment_meta(
                            uri,
                            SegmentKind::File,
                            NaturalUnit::Line,
                            cairn_common::read::BodyFormat::Text,
                        ),
                    )),
                    Err(error) => Produced::Segment(error_segment(
                        uri,
                        format!("Failed to render MAT file: {error}"),
                    )),
                };
            }
            let response = match render_text_from_bytes(&text_bytes, offset, limit, char_offset) {
                Ok(response) => response,
                Err(error) => {
                    return Produced::Segment(error_segment(
                        uri,
                        format!("Failed to read file: {error}"),
                    ))
                }
            };

            if let Some(raw) = raw.filter(|raw| {
                matches!(text_bytes, std::borrow::Cow::Borrowed(_))
                    && !bytes.is_empty()
                    && bytes.len() <= raw.max_bytes
            }) {
                let path = if branch_context.is_some() {
                    resolved_target.relative_path.clone()
                } else {
                    let root = worktree.canonicalize().ok();
                    let path = root
                        .as_deref()
                        .and_then(|root| full_path.strip_prefix(root).ok())
                        .unwrap_or(full_path);
                    path.to_string_lossy().into_owned()
                };
                raw.file = Some((
                    path.replace(std::path::MAIN_SEPARATOR, "/"),
                    String::from_utf8(bytes).expect("the text renderer validated UTF-8"),
                ));
            }

            if let Some(context) = branch_context
                .as_ref()
                .filter(|_| branch.is_none() && search.is_none() && response.shown_lines > 0)
            {
                cairn_core::projects::impact::observe_gap_read(
                    orch,
                    request,
                    &context.project_id,
                    &context.repo_path,
                )
                .await;
            }

            let history = if let Some(ref mode) = issue_history {
                let history =
                    get_file_issue_history(orch, &resolved_target.relative_path, mode).await;
                if history.is_empty() {
                    None
                } else {
                    Some(history)
                }
            } else {
                None
            };

            let mut meta = segment_meta(uri, SegmentKind::File, NaturalUnit::Line, file_format);
            meta.total_units = Some(response.total_lines);
            meta.shown_units = response.shown_lines;
            meta.offset = response.offset;
            meta.limit = response.limit;
            meta.char_continuation = char_offset.is_some();
            Produced::Segment(ReadSegment {
                body: response.content,
                affordance: None,
                images: Vec::new(),
                history,
                meta,
            })
        }
    }
}

async fn get_file_issue_history(
    orch: &Orchestrator,
    file_path: &str,
    mode: &IssueHistoryMode,
) -> String {
    let rows = cairn_db::file_history::for_file(&orch.db.local, file_path)
        .await
        .unwrap_or_default();

    if rows.is_empty() {
        return String::new();
    }

    let mut output = String::from("## Issue History\n\n");
    for row in rows {
        let date = cairn_core::internal::clock::date(row.created_at)
            .unwrap_or_else(|| row.created_at.to_string());
        output.push_str(&format!(
            "- **{}-{}:** {}\n",
            row.project_key, row.issue_number, row.issue_title
        ));
        output.push_str(&format!("- **Change:** {} on {}\n", row.status, date));

        if matches!(mode, IssueHistoryMode::Verbose) {
            if row.additions.is_some() || row.deletions.is_some() {
                output.push_str(&format!(
                    "- **Stats:** +{} -{}\n",
                    row.additions.unwrap_or(0),
                    row.deletions.unwrap_or(0)
                ));
            }
            if let (Some(number), Some(url)) = (row.pr_number, row.pr_url.as_deref()) {
                output.push_str(&format!("- **PR:** [#{}]({})\n", number, url));
            }
            output.push_str(&format!(
                "- **URI:** {}\n",
                build_issue_uri(&row.project_key, row.issue_number)
            ));
        }

        output.push('\n');
    }

    output
}

fn format_directory_listing(dir_path: &std::path::Path) -> String {
    let entries = match std::fs::read_dir(dir_path) {
        Ok(e) => e,
        Err(e) => return format!("Failed to read directory: {}", e),
    };

    let mut dirs: Vec<String> = Vec::new();
    let mut files: Vec<(String, u64)> = Vec::new();

    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().to_string();

        if name == ".git" {
            dirs.push(name);
            continue;
        }

        match entry.file_type() {
            Ok(ft) if ft.is_dir() => dirs.push(name),
            Ok(_) => {
                let size = entry.metadata().map(|m| m.len()).unwrap_or(0);
                files.push((name, size));
            }
            Err(_) => continue,
        }
    }

    dirs.sort_by_key(|a| a.to_lowercase());
    files.sort_by_key(|a| a.0.to_lowercase());

    let mut output = format!("{}/\n", dir_path.display());

    for name in &dirs {
        output.push_str(&format!("  {}/\n", name));
    }

    for (name, size) in &files {
        let size_str = format_file_size(*size);
        output.push_str(&format!("  {:<40} {}\n", name, size_str));
    }

    output
}

fn format_file_size(bytes: u64) -> String {
    if bytes < 1024 {
        format!("{} B", bytes)
    } else if bytes < 1024 * 1024 {
        format!("{:.1} KB", bytes as f64 / 1024.0)
    } else {
        format!("{:.1} MB", bytes as f64 / (1024.0 * 1024.0))
    }
}

fn file_body_format(path: &std::path::Path) -> cairn_common::read::BodyFormat {
    use cairn_common::read::BodyFormat;
    match path.extension().and_then(|ext| ext.to_str()) {
        Some(ext)
            if ["md", "markdown", "mdx"]
                .iter()
                .any(|value| ext.eq_ignore_ascii_case(value)) =>
        {
            BodyFormat::Markdown
        }
        _ => BodyFormat::Text,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_codec::testutil::{commit_all, git, init_repo, write_file};
    use cairn_common::query::parse_query_params;
    use cairn_core::symbols::walk::Unguarded;

    #[test]
    fn level5_mat_file_summary_lists_numeric_variables_and_values() {
        let bytes = include_bytes!("../../../tests/fixtures/matlab/level5.mat");
        let summary = render_mat_file_summary(std::path::Path::new("data.mat"), bytes)
            .expect("recognized MAT file")
            .expect("rendered summary");
        // WHY: the fixture is matfile's MIT-licensed tests/two_arrays.mat.
        assert!(summary.contains("`A`: double [2 × 2]"), "{summary}");
        assert!(summary.contains("preview: [1, 3, 2, 4]"), "{summary}");
        assert!(summary.contains("`B`: double [2 × 3]"), "{summary}");
    }

    #[test]
    fn mat_extension_without_mat_magic_is_not_claimed() {
        assert!(
            render_mat_file_summary(std::path::Path::new("notes.mat"), b"plain text").is_none()
        );
    }

    fn legacy_glob_projection(
        root: &std::path::Path,
        pattern: &str,
        shape: GlobShape<'_>,
    ) -> String {
        let GlobShape {
            offset,
            limit,
            output_mode,
            elide_over,
        } = shape;
        let matcher = cairn_symbols::search_util::build_glob_matcher(pattern).unwrap();
        let mut files: Vec<_> = ignore::WalkBuilder::new(root)
            .hidden(false)
            .build()
            .filter_map(Result::ok)
            .filter(|entry| entry.file_type().is_some_and(|kind| kind.is_file()))
            .filter_map(|entry| {
                let relative = entry.path().strip_prefix(root).ok()?.to_path_buf();
                (matcher.is_match(&relative)
                    || relative
                        .file_name()
                        .is_some_and(|name| matcher.is_match(name)))
                .then_some(relative)
            })
            .collect();
        files.sort();
        let start = resolve_offset(offset, files.len());
        let files = files
            .into_iter()
            .skip(start)
            .take(limit.unwrap_or(usize::MAX));
        match output_mode.unwrap_or("files_with_matches") {
            "files_with_matches" => files
                .map(|path| path.to_string_lossy().into_owned())
                .collect::<Vec<_>>()
                .join("\n"),
            "count" => files
                .map(|path| format!("{}:1", path.display()))
                .collect::<Vec<_>>()
                .join("\n"),
            "content" => files
                .map(|path| {
                    let bytes = std::fs::read(root.join(&path)).unwrap();
                    let body = glob_content_body(bytes, elide_over);
                    format!("=== {} ===\n{body}", path.display())
                })
                .collect::<Vec<_>>()
                .join("\n\n"),
            other => panic!("unexpected mode {other}"),
        }
    }

    fn projection_fixture() -> (
        tempfile::TempDir,
        super::super::object_read::ObjectReadService,
        String,
    ) {
        let dir = tempfile::tempdir().unwrap();
        let repo = dir.path();
        init_repo(repo);
        write_file(repo, "fixture/base-only.txt", b"removed before head\n");
        let base = commit_all(repo, "overlay base");
        std::fs::remove_file(repo.join("fixture/base-only.txt")).unwrap();
        write_file(repo, "fixture/.gitignore", b"ignored/*\n!ignored/keep.rs\n");
        write_file(
            repo,
            "fixture/src/lib.rs",
            b"pub fn visible() {\n    println!(\"needle\");\n}\n",
        );
        write_file(
            repo,
            "fixture/src/app.ts",
            b"export function app() { return 'needle' }\n",
        );
        write_file(repo, "fixture/ignored/drop.rs", b"fn dropped() {}\n");
        write_file(repo, "fixture/ignored/keep.rs", b"fn kept() {}\n");
        write_file(repo, "fixture/notes.txt", b"before\nneedle\nafter\n");
        write_file(repo, "fixture/needle.small", b"needle\n");
        write_file(repo, "fixture/binary.bin", b"needle\0binary\n");
        write_file(repo, "fixture/image.png", b"\x89PNG\r\n\x1a\nfixture");
        write_file(
            repo,
            "fixture/large.txt",
            &vec![b'x'; LARGE_FILE_THRESHOLD as usize + 1],
        );
        git(repo, &["add", "-f", "."]);
        let commit = commit_all(repo, "projection parity");
        let service = super::super::object_read::ObjectReadService::new(
            repo.to_path_buf(),
            commit,
            "fixture".to_string(),
        )
        .unwrap();
        (dir, service, base)
    }

    #[test]
    fn overlay_glob_projection_reports_zero_files_when_nothing_matched() {
        let (dir, service, base) = projection_fixture();
        let registry = cairn_core_base::git::overlay::ProjectOverlayRegistry::default();
        let entries = registry
            .entries(
                "project",
                dir.path(),
                &base,
                service.commit_id(),
                "fixture",
                service.limits(),
            )
            .unwrap();

        for mode in ["files_with_matches", "count", "content"] {
            let projection = run_overlay_glob_projection(
                entries.clone(),
                service.prefix(),
                "render*",
                GlobShape {
                    offset: None,
                    limit: None,
                    output_mode: Some(mode),
                    elide_over: None,
                },
                |_| Ok(Vec::new()),
            )
            .unwrap();
            assert_eq!(projection.files, 0, "mode {mode}");
        }
    }

    #[test]
    fn ignored_direct_grep_routes_materialization_bytes_as_a_single_file() {
        let (dir, service, _) = projection_fixture();
        let ignored_path = "fixture/ignored/generated.log";
        assert!(
            !dir.path().join(ignored_path).exists(),
            "the runner filesystem must not provide the ignored artifact"
        );
        let context = BranchReadContext {
            service: super::super::object_read::ObjectReadService::new(
                dir.path().to_path_buf(),
                service.commit_id().to_string(),
                ignored_path.to_string(),
            )
            .unwrap(),
            repo_path: ignored_path.to_string(),
            project_id: "project".into(),
            repository_path: dir.path().to_path_buf(),
            default_commit_id: service.commit_id().to_string(),
        };

        assert_eq!(
            classify_branch_grep_target(&context).unwrap(),
            BranchGrepTarget::SingleFile
        );
        let plan = classify_branch_direct_read(&context)
            .unwrap()
            .expect_err("ignored object-absent path must request a live materialization read");
        assert_eq!(plan.repo_path, ignored_path);
    }

    #[test]
    fn store_native_branch_projections_match_materialized_filesystem() {
        let (dir, service, base) = projection_fixture();
        let root = dir.path().join("fixture");
        let registry = cairn_core_base::git::overlay::ProjectOverlayRegistry::default();
        let overlay_entries = registry
            .entries(
                "project",
                dir.path(),
                &base,
                service.commit_id(),
                "fixture",
                service.limits(),
            )
            .unwrap();
        let overlay_files = registry
            .load_entries("project", dir.path(), &overlay_entries, service.limits())
            .unwrap();
        assert_eq!(overlay_files, service.files().unwrap());

        for path in [
            "fixture/notes.txt",
            "fixture/binary.bin",
            "fixture/image.png",
        ] {
            let object = super::super::object_read::ObjectReadService::new(
                dir.path().to_path_buf(),
                service.commit_id().to_string(),
                path.to_string(),
            )
            .unwrap()
            .bytes()
            .unwrap();
            assert_eq!(
                object,
                std::fs::read(dir.path().join(path)).unwrap(),
                "{path}"
            );
        }
        let notes = super::super::object_read::ObjectReadService::new(
            dir.path().to_path_buf(),
            service.commit_id().to_string(),
            "fixture/notes.txt".to_string(),
        )
        .unwrap()
        .bytes()
        .unwrap();
        assert_eq!(
            render_text_from_bytes(&notes, Some(1), Some(1), None).unwrap(),
            render_text_from_bytes(
                &std::fs::read(root.join("notes.txt")).unwrap(),
                Some(1),
                Some(1),
                None,
            )
            .unwrap()
        );
        assert_eq!(
            render_text_from_bytes(&notes, None, Some(4), Some(2)).unwrap(),
            render_text_from_bytes(
                &std::fs::read(root.join("notes.txt")).unwrap(),
                None,
                Some(4),
                Some(2),
            )
            .unwrap()
        );

        assert_eq!(
            format_virtual_directory_listing(&root, service.listing().unwrap()),
            format_directory_listing(&root)
        );
        for (mode, elide_over) in ["files_with_matches", "count", "content"]
            .into_iter()
            .flat_map(|mode| [(mode, Some(LARGE_FILE_THRESHOLD)), (mode, None)])
        {
            let shape = GlobShape {
                offset: Some(0),
                limit: Some(8),
                output_mode: Some(mode),
                elide_over,
            };
            let overlay = run_overlay_glob_projection(
                overlay_entries.clone(),
                service.prefix(),
                "*.txt",
                shape,
                |entries| {
                    registry
                        .load_entries("project", dir.path(), entries, service.limits())
                        .map_err(|error| error.to_string())
                },
            )
            .unwrap();
            assert_eq!(
                overlay.body,
                run_object_glob_projection(&service, "*.txt", shape).unwrap(),
                "overlay glob mode {mode}"
            );
            assert_eq!(
                overlay.body,
                legacy_glob_projection(&root, "*.txt", shape),
                "glob mode {mode}"
            );
            if mode == "content" {
                assert_eq!(
                    overlay.body.contains("(file is large:"),
                    elide_over.is_some(),
                    "content elision, elide_over {elide_over:?}"
                );
            }
            assert_eq!(overlay.files, 2, "overlay glob file count, mode {mode}");
        }

        let grep = crate::handlers::search::GrepPayload {
            pattern: "needle".to_string(),
            path: None,
            glob: Some("*.txt".to_string()),
            file_type: None,
            output_mode: Some("content".to_string()),
            context: None,
            after_context: None,
            before_context: None,
            context_alias: Some(1),
            case_insensitive: None,
            line_numbers: Some(true),
            head_limit: None,
            offset: None,
            multiline: None,
            line_window: None,
            only_matching: None,
            exclude: None,
            lines_unaddressable: false,
            whole_lines: false,
        };
        let bounded =
            cairn_core_base::git::overlay::ProjectOverlayRegistry::with_query_capacity(256);
        let load = |entries: &[super::super::object_read::ContentEntry]| {
            bounded
                .load_entries("project", dir.path(), entries, service.limits())
                .map_err(|error| error.to_string())
        };
        let mut scoped_grep = grep.clone();
        scoped_grep.glob = Some("*.small".to_string());
        let selected_grep = crate::handlers::search::render_tree_grep_loading(
            overlay_entries.clone(),
            |entry| entry.path.as_str(),
            &scoped_grep,
            load,
        )
        .unwrap();
        assert_eq!(
            selected_grep.body,
            crate::handlers::search::grep_search(
                scoped_grep.clone(),
                &root,
                "content",
                true,
                Vec::new(),
            )
            .unwrap()
        );
        assert_eq!(
            selected_grep,
            crate::handlers::search::render_tree_grep(&overlay_files, &scoped_grep).unwrap()
        );
        scoped_grep.glob = None;
        let error = crate::handlers::search::render_tree_grep_loading(
            overlay_entries.clone(),
            |entry| entry.path.as_str(),
            &scoped_grep,
            load,
        )
        .unwrap_err();
        assert!(error.contains("aggregate limit"), "{error}");
        assert!(error.contains("glob="), "{error}");

        scoped_grep.file_type = Some("rust".to_string());
        assert_eq!(
            crate::handlers::search::render_tree_grep_loading(
                overlay_entries.clone(),
                |entry| entry.path.as_str(),
                &scoped_grep,
                load,
            )
            .unwrap(),
            crate::handlers::search::render_tree_grep(&overlay_files, &scoped_grep).unwrap()
        );
        for glob in ["*.small", "*.missing"] {
            scoped_grep.glob = Some(glob.to_string());
            assert_eq!(
                crate::handlers::search::render_tree_grep_loading(
                    overlay_entries.clone(),
                    |entry| entry.path.as_str(),
                    &scoped_grep,
                    load,
                )
                .unwrap(),
                crate::handlers::search::render_tree_grep(&overlay_files, &scoped_grep).unwrap()
            );
        }

        let structural_entries = cairn_core::symbols::walk::select_entries(
            overlay_entries.clone(),
            |entry| entry.path.as_str(),
            Some("*.rs"),
        )
        .unwrap();
        let structural_texts = load(&structural_entries)
            .unwrap()
            .into_iter()
            .map(|(path, bytes)| (path, String::from_utf8(bytes).unwrap()))
            .collect::<Vec<_>>();
        assert_eq!(
            cairn_core::symbols::search::search_texts(
                &structural_texts,
                "fn $NAME() { $$$ }",
                None
            ),
            cairn_core::symbols::search::search(
                &root,
                &root,
                "fn $NAME() { $$$ }",
                Some("*.rs"),
                &Unguarded,
            )
        );
        assert_eq!(
            cairn_core::symbols::outline::outline_texts(&structural_texts, None),
            cairn_core::symbols::outline::outline(&root, &root, Some("*.rs"), &Unguarded)
        );
        assert_eq!(
            cairn_core::symbols::nav::query_texts(
                &structural_texts,
                Some(cairn_core::symbols::nav::SymbolOp::Definition),
                "visible",
                None,
                &cairn_core::symbols::nav::NavProjection::default(),
            ),
            cairn_core::symbols::nav::query(
                &root,
                &root,
                Some(cairn_core::symbols::nav::SymbolOp::Definition),
                "visible",
                Some("*.rs"),
                &cairn_core::symbols::nav::NavProjection::default(),
                &Unguarded,
            )
        );
        assert!(load(
            &cairn_core::symbols::walk::select_entries(
                overlay_entries.clone(),
                |entry| entry.path.as_str(),
                None,
            )
            .unwrap()
        )
        .unwrap_err()
        .contains("aggregate limit"));

        let files = service.files().unwrap();
        let object_grep = crate::handlers::search::render_tree_grep(&overlay_files, &grep).unwrap();
        assert_eq!(
            object_grep,
            crate::handlers::search::render_tree_grep(&files, &grep).unwrap()
        );
        let filesystem_grep =
            crate::handlers::search::grep_search(grep.clone(), &root, "content", true, Vec::new())
                .unwrap();
        assert_eq!(object_grep.body, filesystem_grep);

        let mut binary_grep = grep.clone();
        binary_grep.glob = None;
        assert_eq!(
            crate::handlers::search::render_tree_grep(&overlay_files, &binary_grep),
            crate::handlers::search::render_tree_grep(&files, &binary_grep)
        );

        let object_ast = run_object_ast(&service, "fixture", "fn $NAME() { $$$ }", || {
            cairn_core::symbols::search::search_loaded_entries(
                overlay_entries.clone(),
                "fn $NAME() { $$$ }",
                None,
                |entry| entry.path.as_str(),
                load,
            )
        })
        .unwrap()
        .0;
        let filesystem_ast = cairn_core::symbols::search::search(
            &root,
            &root,
            "fn $NAME() { $$$ }",
            Some("*.rs"),
            &Unguarded,
        );
        assert_eq!(object_ast, filesystem_ast);
        let overlay_texts = overlay_files
            .iter()
            .filter_map(|(path, bytes)| {
                String::from_utf8(bytes.clone())
                    .ok()
                    .map(|text| (path.clone(), text))
            })
            .collect::<Vec<_>>();
        assert_eq!(
            cairn_core::symbols::search::search_texts(
                &overlay_texts,
                "fn $NAME() { $$$ }",
                Some("*.rs")
            ),
            object_ast
        );

        let object_outline = run_object_outline(&service, "fixture", Some("*.rs"))
            .unwrap()
            .0;
        let filesystem_outline =
            cairn_core::symbols::outline::outline(&root, &root, Some("*.rs"), &Unguarded);
        assert_eq!(object_outline, filesystem_outline);
        assert_eq!(
            cairn_core::symbols::outline::outline_texts(&overlay_texts, Some("*.rs")),
            object_outline
        );
    }

    fn payload() -> ReadFilePayload {
        ReadFilePayload {
            path: "file:x.rs".to_string(),
            offset: None,
            limit: None,
            issue_history: None,
        }
    }

    fn project(query: &str) -> Result<FileProjection, String> {
        let params = parse_query_params(query).unwrap();
        parse_file_projection(&params, &payload())
    }

    #[test]
    fn grep_with_limit_aliases_to_head_limit() {
        let (projection, _, _, _, _, _) = project("grep=foo&limit=2").unwrap();
        match projection {
            ReadProjection::Grep(grep) => assert_eq!(grep.head_limit, Some(2)),
            other => panic!("expected grep projection, got {other:?}"),
        }
    }

    #[test]
    fn empty_grep_is_rejected() {
        project("grep=").unwrap_err();
    }

    #[test]
    fn grep_with_bare_case_insensitive_flag_is_accepted() {
        let (projection, _, _, _, _, _) = project("grep=foo&-i&-C=3").unwrap();
        match projection {
            ReadProjection::Grep(grep) => {
                assert_eq!(grep.case_insensitive, Some(true));
                assert_eq!(grep.context_alias, Some(3));
            }
            other => panic!("expected grep projection, got {other:?}"),
        }
    }

    #[test]
    fn outline_is_a_flag_set_bare_or_by_value() {
        for query in ["outline", "outline=true", "outline=1"] {
            let (projection, ..) = project(query).unwrap();
            assert!(
                matches!(projection, ReadProjection::Outline { .. }),
                "{query}: {projection:?}"
            );
        }
        for query in ["outline=false", "outline=0&offset=2"] {
            let (projection, ..) = project(query).unwrap();
            assert!(
                matches!(projection, ReadProjection::None),
                "{query}: {projection:?}"
            );
        }
        let error = project("outline=maybe").unwrap_err();
        assert!(error.contains("`outline=true|false|1|0`"), "{error}");
    }

    #[test]
    fn glob_with_offset_and_limit_still_slices() {
        let (projection, _, _, _, _, _) = project("glob=*.rs&offset=1&limit=3").unwrap();
        match projection {
            ReadProjection::Glob {
                pattern,
                offset,
                limit,
                output_mode,
            } => {
                assert_eq!(pattern, "*.rs");
                assert_eq!(offset, Some(1));
                assert_eq!(limit, Some(3));
                assert_eq!(output_mode, None);
            }
            other => panic!("expected glob projection, got {other:?}"),
        }
    }

    #[test]
    fn glob_output_mode_accepts_count_and_rejects_an_unknown_mode() {
        let (projection, _, _, _, _, _) = project("glob=*.rs&output_mode=count").unwrap();
        assert!(matches!(
            projection,
            ReadProjection::Glob {
                output_mode: Some(ref mode),
                ..
            } if mode == "count"
        ));
        project("glob=*.rs&output_mode=bogus").unwrap_err();
    }

    #[test]
    fn branch_query_is_accepted_on_file_projections_unless_empty() {
        let (projection, _, _, _, _, branch) = project("branch=main").unwrap();
        assert!(matches!(projection, ReadProjection::None));
        assert_eq!(branch.as_deref(), Some("main"));

        let (projection, _, _, _, _, branch) =
            project("grep=needle&branch=agent/cairn-1-builder-0").unwrap();
        assert!(matches!(projection, ReadProjection::Grep(_)));
        assert_eq!(branch.as_deref(), Some("agent/cairn-1-builder-0"));

        let (projection, _, _, _, _, branch) =
            project("glob=**/*.rs&branch=cairn://p/cairn/1/1/builder").unwrap();
        assert!(matches!(projection, ReadProjection::Glob { .. }));
        assert_eq!(branch.as_deref(), Some("cairn://p/cairn/1/1/builder"));

        project("branch=").unwrap_err();
    }

    #[test]
    fn a_key_colliding_with_a_grep_ampersand_names_the_escape() {
        project("grep=a&state").unwrap_err();
    }

    fn text(bytes: &[u8], offset: Option<i64>, limit: Option<usize>) -> (String, usize, usize) {
        let response = render_text_from_bytes(bytes, offset, limit, None).unwrap();
        assert_eq!(response.kind, "text");
        assert_eq!(response.limit, limit);
        assert!(response.history.is_none());
        (response.content, response.total_lines, response.offset)
    }

    #[test]
    fn render_text_offset_and_limit_combine() {
        let (content, total, offset) = text(b"a\nb\nc\nd\n", Some(1), Some(2));
        assert_eq!(content, "     2\tb\n     3\tc");
        assert_eq!(total, 4);
        assert_eq!(offset, 1);
    }

    #[test]
    fn render_text_negative_offset_tails() {
        let (content, total, offset) = text(b"a\nb\nc\nd\n", Some(-2), None);
        assert_eq!(content, "     3\tc\n     4\td");
        assert_eq!(total, 4);
        assert_eq!(offset, 2);
    }

    #[test]
    fn render_text_empty_file_is_blank() {
        let (content, total, offset) = text(b"", None, None);
        assert_eq!(content, "");
        assert_eq!(total, 0);
        assert_eq!(offset, 0);
    }

    #[test]
    fn render_text_char_offset_skips_first_line_text() {
        let (content, _total, _offset) = text_with(b"abcdef\nghij\n", None, None, Some(3));
        assert_eq!(content, "     1\tdef\n     2\tghij");
    }

    fn text_with(
        bytes: &[u8],
        offset: Option<i64>,
        limit: Option<usize>,
        char_offset: Option<usize>,
    ) -> (String, usize, usize) {
        let response = render_text_from_bytes(bytes, offset, limit, char_offset).unwrap();
        (response.content, response.total_lines, response.offset)
    }

    async fn grep_test_orch() -> (
        cairn_core::internal::orchestrator::Orchestrator,
        tempfile::TempDir,
    ) {
        use cairn_core::internal::orchestrator::OrchestratorBuilder;
        use cairn_core_base::db::DbState;
        use cairn_core_base::services::testing::TestServicesBuilder;
        use cairn_core_base::storage::{LocalDb, SearchIndex};
        use std::sync::Arc;

        let local =
            LocalDb::open_migrated_for_test(tempfile::tempdir().unwrap().keep().join("t.db"))
                .await
                .unwrap();
        let search =
            Arc::new(SearchIndex::open_or_create(tempfile::tempdir().unwrap().keep()).unwrap());
        let db = Arc::new(DbState::new(Arc::new(local), search));
        let worktree = tempfile::tempdir().unwrap();
        let orch = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            worktree.path().to_path_buf(),
            cairn_core::surface_testing::surface_ports(),
        )
        .build();
        (orch, worktree)
    }

    fn grep_request(cwd: &std::path::Path) -> McpCallbackRequest {
        McpCallbackRequest {
            callback_id: None,
            answer_bound_ms: None,
            thread_id: None,
            cwd: cwd.display().to_string(),
            run_id: None,
            tool: "read_batch".to_string(),
            payload: serde_json::json!({}),
            tool_use_id: None,
            origin: None,
        }
    }

    async fn grep_segment(
        orch: &Orchestrator,
        worktree: &std::path::Path,
        target: &str,
    ) -> ReadSegment {
        let payload = ReadFilePayload {
            path: target.to_string(),
            offset: None,
            limit: None,
            issue_history: None,
        };
        match produce_file_segment(orch, &grep_request(worktree), &payload).await {
            Produced::Segment(seg) => seg,
            Produced::Suspended(_) | Produced::Declined(_) | Produced::Effectful(_) => {
                panic!("unexpected fence suspension")
            }
        }
    }

    #[tokio::test]
    async fn successful_project_file_read_records_only_new_exploration_gaps() {
        let Some(bin) = cairn_vcs::jj::testing::jj_bin() else {
            return;
        };
        let (orch, home) = grep_test_orch().await;
        let repo = tempfile::tempdir().unwrap();
        init_repo(repo.path());
        write_file(repo.path(), "src/seed.rs", b"pub fn seed_function() {}\n");
        write_file(repo.path(), "src/gap.rs", b"pub fn gap_function() {}\n");
        commit_all(repo.path(), "fixture");
        git(repo.path(), &["branch", "topic"]);
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let store = cairn_core_base::jj::project_store_dir(home.path(), repo.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        let db = &orch.db.local;
        let repo_path = repo.path().to_string_lossy().replace('\'', "''");
        db.execute_script(format!(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
               VALUES ('p', 'default', 'P', 'prj', '{repo_path}', 'main', 1, 1);
             INSERT INTO issues(id, project_id, number, title, created_at, updated_at)
               VALUES ('i', 'p', 1, 'I', 1, 1);
             INSERT INTO jobs(id, issue_id, project_id, branch, status, created_at, updated_at)
               VALUES ('j', 'i', 'p', 'topic', 'running', 1, 1);
             INSERT INTO runs(id, job_id, issue_id, project_id, status, created_at, updated_at)
               VALUES ('r', 'j', 'i', 'p', 'running', 1, 1);"
        )).await.unwrap();
        let mut request = grep_request(home.path());
        request.run_id = Some("r".to_owned());
        request.callback_id = Some("explore".to_owned());
        let seeds = ["src/seed.rs".to_string()];
        cairn_core::projects::impact::remember_exploration(
            &orch,
            &request,
            "p",
            &seeds,
            std::iter::empty(),
        )
        .await;
        request.callback_id = Some("follow-up".to_owned());
        for (path, expected) in [
            ("src/missing.rs", None),
            ("src/gap.rs", Some("gap_function")),
            ("src/gap.rs", Some("gap_function")),
        ] {
            let payload = ReadFilePayload {
                path: format!("file:{path}"),
                issue_history: None,
                offset: None,
                limit: None,
            };
            let Produced::Segment(segment) = produce_file_segment(&orch, &request, &payload).await
            else {
                panic!("expected a file segment");
            };
            if let Some(expected) = expected {
                assert!(segment.body.contains(expected), "{}", segment.body);
            }
        }
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs() as i64;
        let edges = cairn_db::living_impact::ranked_adjacent(db, "p", &seeds, now)
            .await
            .unwrap();
        assert_eq!(edges.len(), 1, "{edges:?}");
        assert_eq!(edges[0].left, "src/gap.rs");
        assert!(
            edges[0].weight <= 1.0 && edges[0].weight > 0.99,
            "{edges:?}"
        );
    }

    #[tokio::test]
    async fn directory_grep_with_context_renders_content_and_counts_matches() {
        let (orch, worktree) = grep_test_orch().await;
        std::fs::create_dir(worktree.path().join("d")).unwrap();
        std::fs::write(
            worktree.path().join("d/a.txt"),
            "alpha\nbeta\nNEEDLE\ngamma\ndelta\n",
        )
        .unwrap();

        let seg = grep_segment(&orch, worktree.path(), "file:d?grep=NEEDLE&-C=1").await;

        assert_eq!(seg.meta.match_count, Some(1), "body:\n{}", seg.body);
        assert_eq!(seg.meta.file_count, Some(1));
    }

    #[tokio::test]
    async fn directory_grep_explicit_files_with_matches_overrides_context() {
        let (orch, worktree) = grep_test_orch().await;
        std::fs::create_dir(worktree.path().join("d")).unwrap();
        std::fs::write(
            worktree.path().join("d/a.txt"),
            "alpha\nbeta\nNEEDLE\ngamma\ndelta\n",
        )
        .unwrap();

        let seg = grep_segment(
            &orch,
            worktree.path(),
            "file:d?grep=NEEDLE&-C=1&output_mode=files_with_matches",
        )
        .await;

        assert_eq!(
            seg.body.trim(),
            "a.txt",
            "expected paths only, got:\n{}",
            seg.body
        );
        assert!(
            !seg.body.contains("NEEDLE"),
            "explicit fwm must not render content"
        );
        assert_eq!(seg.meta.match_count, None);
    }

    #[test]
    fn logical_single_file_grep_defaults_to_content_without_a_host_path() {
        let payload = grep_projection("grep=needle");
        let logical = std::path::Path::new("src/does/not/exist/on/this/host.rs");
        assert!(!logical.is_file());

        assert_eq!(
            resolve_grep_target_mode(Some(BranchGrepTarget::SingleFile), logical, &payload),
            (true, "content".to_string())
        );
        assert_eq!(
            resolve_grep_target_mode(Some(BranchGrepTarget::Tree), logical, &payload),
            (false, "files_with_matches".to_string())
        );

        let payload = grep_projection("grep=needle&glob=*.rs");
        assert_eq!(
            resolve_grep_target_mode(
                Some(BranchGrepTarget::SingleFile),
                std::path::Path::new("src/lib.rs"),
                &payload
            ),
            (false, "files_with_matches".to_string())
        );
    }

    #[test]
    fn a_file_grep_accepts_every_grep_modifier() {
        let accepted = file_read_accepted_keys(&[QueryParam {
            key: "grep".into(),
            value: "x".into(),
        }]);
        for key in cairn_common::query::GREP_MODIFIER_KEYS {
            assert!(accepted.contains(key), "file grep must accept `{key}`");
        }
        assert_eq!(
            grep_projection("grep=x&exclude=y").exclude.as_deref(),
            Some("y")
        );
    }

    fn grep_projection(query: &str) -> crate::handlers::search::GrepPayload {
        match project(query).unwrap().0 {
            ReadProjection::Grep(payload) => payload,
            other => panic!("expected grep projection, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn grep_header_counts_follow_the_output_mode() {
        let (orch, worktree) = grep_test_orch().await;
        std::fs::create_dir(worktree.path().join("d")).unwrap();
        std::fs::write(worktree.path().join("d/a.txt"), "NEEDLE\nx\nNEEDLE\n").unwrap();
        std::fs::write(worktree.path().join("d/b.txt"), "y\nNEEDLE\n").unwrap();

        let tree_files = grep_segment(&orch, worktree.path(), "file:d?grep=NEEDLE").await;
        assert_eq!(tree_files.meta.match_count, None);
        assert_eq!(tree_files.meta.file_count, Some(2), "{}", tree_files.body);

        let tree_count = grep_segment(
            &orch,
            worktree.path(),
            "file:d?grep=NEEDLE&output_mode=count",
        )
        .await;
        assert_eq!(tree_count.meta.match_count, Some(3), "{}", tree_count.body);
        assert_eq!(tree_count.meta.file_count, Some(2));

        let file_files = grep_segment(
            &orch,
            worktree.path(),
            "file:d/a.txt?grep=NEEDLE&output_mode=files_with_matches",
        )
        .await;
        assert_eq!(file_files.meta.match_count, None);
        assert_eq!(file_files.meta.file_count, Some(1), "{}", file_files.body);

        let file_count = grep_segment(
            &orch,
            worktree.path(),
            "file:d/a.txt?grep=NEEDLE&output_mode=count",
        )
        .await;
        assert_eq!(file_count.meta.match_count, Some(2), "{}", file_count.body);
        assert_eq!(file_count.meta.file_count, None);
    }

    #[tokio::test]
    async fn grep_failure_is_an_error_segment_not_a_counted_result() {
        let (orch, worktree) = grep_test_orch().await;
        std::fs::create_dir(worktree.path().join("d")).unwrap();
        std::fs::write(worktree.path().join("d/a.txt"), "NEEDLE\n").unwrap();

        let tree = grep_segment(&orch, worktree.path(), "file:d?grep=(unclosed").await;
        assert_eq!(tree.meta.kind, SegmentKind::Error, "{}", tree.body);
        assert_eq!(tree.meta.match_count, None);
        assert_eq!(tree.meta.file_count, None);

        for target in [
            "file:d/a.txt?grep=(unclosed",
            "file:d/a.txt?grep=(unclosed&output_mode=files_with_matches",
            "file:d/a.txt?grep=(unclosed&output_mode=count",
        ] {
            let segment = grep_segment(&orch, worktree.path(), target).await;
            assert_eq!(segment.meta.kind, SegmentKind::Error, "{target}");
            assert_eq!(segment.meta.match_count, None, "{target}");
            assert_eq!(segment.meta.file_count, None, "{target}");
        }
    }

    #[tokio::test]
    async fn grep_with_no_matches_reports_zero_in_every_mode() {
        let (orch, worktree) = grep_test_orch().await;
        std::fs::create_dir(worktree.path().join("d")).unwrap();
        std::fs::write(worktree.path().join("d/a.txt"), "alpha\nbeta\n").unwrap();

        let tree = grep_segment(&orch, worktree.path(), "file:d?grep=ABSENT").await;
        assert_eq!(tree.meta.match_count, None);
        assert_eq!(tree.meta.file_count, Some(0));

        let file = grep_segment(&orch, worktree.path(), "file:d/a.txt?grep=ABSENT").await;
        assert_eq!(file.meta.match_count, Some(0));
        assert_eq!(file.meta.file_count, None);
    }

    #[tokio::test]
    async fn symbol_projection_matches_archive_and_expands_leading_docs() {
        let (orch, worktree) = grep_test_orch().await;
        let bytes = b"// not a doc\n\n/// Attached docs\n#[cfg(test)]\n#[tokio::test]\nasync fn test_it() {\n    assert!(true);\n}\nfn other() {}\n";
        std::fs::write(worktree.path().join("a.rs"), bytes).unwrap();
        let target = "file:a.rs?symbol=test_it";
        let live = grep_segment(&orch, worktree.path(), target).await;
        assert_eq!(
            live,
            produce_archived_file_segment(target, bytes, ReadComposition::Current).unwrap()
        );
        assert_eq!(
            live.body,
            "3:/// Attached docs\n4:#[cfg(test)]\n5:#[tokio::test]\n6:async fn test_it() {\n7:    assert!(true);\n8:}"
        );
        assert_eq!((live.meta.offset, live.meta.shown_units), (2, 6));
        assert_eq!(live.meta.limit, Some(6));

        let missing = grep_segment(&orch, worktree.path(), "file:a.rs?symbol=missing").await;
        assert_eq!(missing.meta.kind, SegmentKind::Error);
        assert!(missing
            .body
            .contains("Top-level outline symbols: test_it, other"));

        let directory = grep_segment(&orch, worktree.path(), "file:.?symbol=test_it").await;
        assert_eq!(directory.meta.kind, SegmentKind::Error);
        assert!(directory.body.contains("requires a single file"));

        for (path, bytes) in [("notes.txt", &b"hello"[..]), ("binary.rs", &b"abc\0"[..])] {
            let segment = produce_archived_file_segment(
                &format!("file:{path}?symbol=test_it"),
                bytes,
                ReadComposition::Current,
            )
            .unwrap();
            assert_eq!(segment.meta.kind, SegmentKind::Error);
            assert!(segment
                .body
                .contains("?symbol= does not support this file type"));
        }
    }

    #[test]
    fn symbol_projection_refuses_conflicting_keys_and_payload_paging() {
        for extra in [
            "outline",
            "outline=false",
            "grep=",
            "ast=fn",
            "glob=*.rs",
            "offset=0",
            "limit=2",
            "char_offset=1",
        ] {
            let target = format!("file:a.rs?symbol=test_it&{extra}");
            let error = archived_file_target_support(&target).unwrap_err();
            assert!(
                error.contains("Cannot combine ?symbol="),
                "{target}: {error}"
            );
            if extra == "grep=" {
                assert!(error.contains("%26"));
            }
        }
        assert!(archived_file_target_support("file:a.rs?symbol=")
            .unwrap_err()
            .contains("Empty 'symbol'"));
        let path = "file:a.rs?symbol=test_it";
        let payload = ReadFilePayload {
            path: path.into(),
            offset: Some(1),
            limit: None,
            issue_history: None,
        };
        let params = split_target_query(path).unwrap().params;
        assert!(parse_file_projection(&params, &payload)
            .unwrap_err()
            .contains("offset"));
    }

    #[test]
    fn symbol_projection_hash_hint_preserves_ref_or_converts_line_range() {
        for (target, expected) in [
            (
                "file:src/query.rs#ImpactGraph::query",
                "file:src/query.rs?symbol=ImpactGraph::query",
            ),
            (
                "file:a.rs#Foo?branch=agent/x",
                "file:a.rs?branch=agent%2Fx&symbol=Foo",
            ),
            ("file:a.rs#L10", "file:a.rs?offset=9&limit=1"),
            (
                "file:a.rs#L10-L20?branch=x",
                "file:a.rs?branch=x&offset=9&limit=11",
            ),
        ] {
            assert!(
                missing_hash_hint(target).unwrap().contains(expected),
                "{target}"
            );
        }
        assert!(missing_hash_hint("file:a.rs?branch=x#Foo").is_none());
        assert!(file_window_address("file:a?b.rs", None, 0, 1).is_none());
    }

    #[test]
    fn archived_image_target_produces_image_block_not_json() {
        let bytes = b"\x89PNG\r\n\x1a\nbinary-bytes\x00\xff";
        let segment =
            produce_archived_file_segment("file:logo.png", bytes, ReadComposition::Current)
                .unwrap();
        assert_eq!(segment.meta.kind, SegmentKind::Image);
        assert!(segment.body.is_empty(), "image segments carry no text body");
        assert_eq!(segment.images.len(), 1);
        assert_eq!(segment.images[0].mime_type, "image/png");
        let expected = base64::Engine::encode(&base64::engine::general_purpose::STANDARD, bytes);
        assert_eq!(segment.images[0].data, expected);
    }

    #[test]
    fn archived_target_support_matches_what_the_renderer_refuses() {
        let refused = [
            "file:a.ts?branch=agent/x-builder-0",
            "file:a.ts?grep=beta&branch=agent/x-builder-0&-C=2&head_limit=12",
            "file:a.ts?issue_history=true",
            "file:src?glob=**/*.ts",
            "file:src?grep=beta&glob=**/*.ts",
            "file:src?ast=foo($A)&glob=**/*.ts",
            "file:src?outline&glob=**/*.ts",
        ];
        for target in refused {
            let reason = archived_file_target_support(target).unwrap_err();
            assert_eq!(
                produce_archived_file_segment(target, b"alpha\nbeta\n", ReadComposition::Current)
                    .unwrap_err(),
                reason,
                "{target}"
            );
        }
        for target in [
            "file:a.ts",
            "file:a.ts?offset=2&limit=1",
            "file:a.ts?grep=beta&-C=2",
            "file:a.ts?ast=foo($A)",
            "file:a.ts?outline",
        ] {
            archived_file_target_support(target).unwrap();
            produce_archived_file_segment(target, b"alpha\nbeta\n", ReadComposition::Current)
                .unwrap();
        }
    }
}
