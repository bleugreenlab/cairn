use cairn_common::query::QueryParam;
use cairn_core::internal::authorization::protected::{read_guard, HostWalk};
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::GrepWindow;
use cairn_symbols::search_util::{
    build_glob_matcher, order_grep_lines, render_grep_rows, GrepLine,
};
use grep_searcher::SinkError;
use serde::{Deserialize, Serialize};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

pub fn render_tree_grep(
    files: &[(String, Vec<u8>)],
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let (matcher, selection) = prepare_tree_grep(payload)?;
    let selected = files
        .iter()
        .filter(|(path, _)| selection.matches_glob(Path::new(path)))
        .count();
    render_selected_tree_grep(
        files
            .iter()
            .filter(|(path, _)| selection.matches(Path::new(path))),
        payload,
        &matcher,
        selected,
    )
}

pub(crate) fn render_tree_grep_loading<T>(
    entries: Vec<T>,
    path: impl Fn(&T) -> &str,
    payload: &GrepPayload,
    load: impl FnOnce(&[T]) -> Result<Vec<(String, Vec<u8>)>, String>,
) -> Result<GrepWindow, String> {
    let (matcher, selection) = prepare_tree_grep(payload)?;
    let files_selected = entries
        .iter()
        .filter(|entry| selection.matches_glob(Path::new(path(entry))))
        .count();
    let entries = entries
        .into_iter()
        .filter(|entry| selection.matches(Path::new(path(entry))))
        .collect::<Vec<_>>();
    render_selected_tree_grep(&load(&entries)?, payload, &matcher, files_selected)
}

fn prepare_tree_grep(payload: &GrepPayload) -> Result<(GrepMatcher, TreeGrepSelection), String> {
    let output_mode = payload
        .output_mode
        .as_deref()
        .unwrap_or("files_with_matches");
    if !matches!(output_mode, "files_with_matches" | "count" | "content") {
        return Err(format!(
            "Invalid output_mode '{}'. Must be 'content', 'files_with_matches', or 'count'.",
            output_mode
        ));
    }
    let matcher = build_grep_matcher(payload)?;
    let selection = TreeGrepSelection::new(payload)?;
    Ok((matcher, selection))
}

pub(crate) struct TreeGrepSelection {
    glob: Option<globset::GlobSet>,
    file_types: Option<ignore::types::Types>,
}

impl TreeGrepSelection {
    pub(crate) fn new(payload: &GrepPayload) -> Result<Self, String> {
        let glob = payload
            .glob
            .as_deref()
            .map(build_glob_matcher)
            .transpose()?;
        let file_types = match payload.file_type.as_deref() {
            Some(file_type) => {
                let mut builder = ignore::types::TypesBuilder::new();
                builder.add_defaults();
                builder.select(file_type);
                Some(
                    builder
                        .build()
                        .map_err(|error| format!("Invalid file type '{}': {}", file_type, error))?,
                )
            }
            None => None,
        };
        Ok(Self { glob, file_types })
    }

    pub(crate) fn matches_glob(&self, path: &Path) -> bool {
        self.glob.as_ref().is_none_or(|matcher| {
            matcher.is_match(path) || path.file_name().is_some_and(|name| matcher.is_match(name))
        })
    }

    pub(crate) fn matches(&self, path: &Path) -> bool {
        self.matches_glob(path)
            && self
                .file_types
                .as_ref()
                .is_none_or(|types| types.matched(path, false).is_whitelist())
    }
}

fn render_selected_tree_grep<'a>(
    files: impl IntoIterator<Item = &'a (String, Vec<u8>)>,
    payload: &GrepPayload,
    matcher: &GrepMatcher,
    files_selected: usize,
) -> Result<GrepWindow, String> {
    let output_mode = payload
        .output_mode
        .as_deref()
        .unwrap_or("files_with_matches");
    let shape = LineShape::for_payload(payload)?;
    let mut tree = CollectedTree {
        files_selected,
        ..Default::default()
    };
    for (path, bytes) in files {
        let mut searcher = build_grep_searcher(payload, grep_searcher::BinaryDetection::quit(0));
        grep_collect_into(
            &mut searcher,
            matcher,
            path,
            GrepSource::Bytes(bytes),
            output_mode,
            None,
            &mut tree.lines,
        )?;
    }
    Ok(finish_tree_grep(tree, payload, output_mode, &shape))
}

#[derive(Debug, Default)]
struct CollectedTree {
    lines: Vec<GrepLine>,
    // WHY: `ignore`'s whitelist override skips its type and ignore-file filters, so the
    // walk and the in-memory set count the same files only when a glob selects them.
    files_selected: usize,
}

fn finish_tree_grep(
    tree: CollectedTree,
    payload: &GrepPayload,
    output_mode: &str,
    shape: &LineShape,
) -> GrepWindow {
    let mut window = window_grep_lines(
        tree.lines,
        payload.no_matches_body(),
        output_mode,
        payload.line_numbers.unwrap_or(true),
        payload.offset.unwrap_or(0) as usize,
        payload.head_limit,
        grep_context_window(payload),
        shape,
    );
    if let Some(glob) = payload.glob.as_deref() {
        if tree.files_selected == 0 {
            window.body = grep_glob_no_files_body(glob, &payload.pattern);
        }
    }
    window
}

pub(crate) fn grep_glob_no_files_body(glob: &str, pattern: &str) -> String {
    let mut body =
        format!("glob '{glob}' matched no files, so pattern '{pattern}' searched nothing");
    if glob.chars().any(char::is_whitespace) {
        body.push_str(
            "\nThe glob contains whitespace: if a space was meant to separate query keys, \
             separate them with '&' instead.",
        );
    }
    body
}

fn begin_walk(orch: &Orchestrator, root: &Path) -> Result<HostWalk, String> {
    HostWalk::begin(read_guard(&orch.config_dir), orch.sandbox_deny_read(), root)
}

const WALK_TIMEOUT: Duration = Duration::from_secs(30);
const GREP_TIMEOUT: Duration = Duration::from_secs(30);

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GlobPayload {
    pattern: String,
    path: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GrepPayload {
    pub pattern: String,
    pub path: Option<String>,
    pub glob: Option<String>,
    #[serde(rename = "type")]
    pub file_type: Option<String>,
    pub output_mode: Option<String>,
    pub context: Option<u32>,
    #[serde(rename = "-A")]
    pub after_context: Option<u32>,
    #[serde(rename = "-B")]
    pub before_context: Option<u32>,
    #[serde(rename = "-C")]
    pub context_alias: Option<u32>,
    #[serde(rename = "-i")]
    pub case_insensitive: Option<bool>,
    #[serde(rename = "-n")]
    pub line_numbers: Option<bool>,
    pub head_limit: Option<u32>,
    pub offset: Option<u32>,
    pub multiline: Option<bool>,
    #[serde(skip)]
    pub line_window: Option<(i64, Option<usize>)>,
    #[serde(default)]
    pub only_matching: Option<bool>,
    #[serde(skip)]
    pub lines_unaddressable: bool,
    #[serde(skip)]
    pub whole_lines: bool,
    #[serde(default)]
    pub exclude: Option<String>,
}

impl GrepPayload {
    pub fn no_matches_body(&self) -> String {
        grep_no_matches_body(&self.pattern, self.exclude.as_deref())
    }

    pub fn for_reader(mut self, request: &McpCallbackRequest) -> Self {
        self.whole_lines = !request.is_model_facing();
        self
    }
}

fn resolve_search_dir(cwd: &str, path: Option<&str>) -> PathBuf {
    match path {
        Some(p) => {
            let p = Path::new(p);
            if p.is_absolute() {
                p.to_path_buf()
            } else {
                Path::new(cwd).join(p)
            }
        }
        None => PathBuf::from(cwd),
    }
}

fn default_grep_output_mode(single_file: bool) -> &'static str {
    if single_file {
        "content"
    } else {
        "files_with_matches"
    }
}

pub(crate) fn resolve_grep_output_mode(
    explicit: Option<&str>,
    requested_context: bool,
    single_file: bool,
) -> &str {
    explicit.unwrap_or_else(|| {
        if requested_context {
            "content"
        } else {
            default_grep_output_mode(single_file)
        }
    })
}

pub(crate) struct GlobMatches {
    pub search_dir: PathBuf,
    pub pattern: String,
    pub paths: Vec<PathBuf>,
    pub timed_out: bool,
    pub walk: HostWalk,
}

pub(crate) async fn glob_matched_paths(
    orch: &Orchestrator,
    request: &McpCallbackRequest,
) -> Result<GlobMatches, String> {
    let payload: GlobPayload = serde_json::from_value(request.payload.clone())
        .map_err(|e| format!("Invalid payload: {}", e))?;

    let search_dir = resolve_search_dir(&request.cwd, payload.path.as_deref());
    log::info!(
        "glob called: pattern={}, dir={}",
        payload.pattern,
        search_dir.display()
    );

    build_glob_matcher(&payload.pattern)?;

    let walk = begin_walk(orch, &search_dir)?;

    let pattern = payload.pattern.clone();
    let search_dir_for_walk = search_dir.clone();
    let filter = walk.clone();
    let result = tokio::time::timeout(
        WALK_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            glob_matched_paths_walk(search_dir_for_walk, pattern, filter)
        }),
    )
    .await;

    let (paths, timed_out) = match result {
        Ok(Ok(Ok((paths, timed_out)))) => (paths, timed_out),
        Ok(Ok(Err(error))) => return Err(error),
        Ok(Err(error)) => return Err(format!("glob task failed: {}", error)),
        Err(_) => {
            log::warn!("glob walk timed out after {:?}", WALK_TIMEOUT);
            (Vec::new(), true)
        }
    };

    Ok(GlobMatches {
        search_dir,
        pattern: payload.pattern,
        paths,
        timed_out,
        walk,
    })
}

pub(crate) fn glob_matched_paths_walk(
    search_dir: PathBuf,
    pattern: String,
    walk: HostWalk,
) -> Result<(Vec<PathBuf>, bool), String> {
    let matcher = build_glob_matcher(&pattern)?;
    let walker = ignore::WalkBuilder::new(&search_dir)
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .filter_entry(move |entry| walk.admits(entry.path()))
        .build();

    let deadline = std::time::Instant::now() + WALK_TIMEOUT;
    let mut matches: Vec<(PathBuf, std::time::SystemTime)> = Vec::new();
    let mut timed_out = false;

    for entry in walker {
        if std::time::Instant::now() > deadline {
            log::warn!("glob walk timed out after {:?}", WALK_TIMEOUT);
            timed_out = true;
            break;
        }
        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };
        if entry.file_type().is_none_or(|ft| ft.is_dir()) {
            continue;
        }
        let path = entry.path();
        let relative = path.strip_prefix(&search_dir).unwrap_or(path);
        if matcher.is_match(relative) {
            let mtime = entry
                .metadata()
                .ok()
                .and_then(|m| m.modified().ok())
                .unwrap_or(std::time::UNIX_EPOCH);
            matches.push((relative.to_path_buf(), mtime));
        }
    }

    matches.sort_by_key(|entry| std::cmp::Reverse(entry.1));
    Ok((matches.into_iter().map(|(p, _)| p).collect(), timed_out))
}

pub(crate) fn glob_timeout_warning() -> String {
    format!(
        "\n\n[WARNING: Search timed out after {}s — results are incomplete. \
         Try a more specific path or pattern to narrow the search.]",
        WALK_TIMEOUT.as_secs()
    )
}

pub(crate) fn glob_no_matches_body(pattern: &str, location: impl std::fmt::Display) -> String {
    format!("No files matched pattern '{pattern}' in {location}")
}

#[derive(Debug, Clone)]
pub(crate) struct PathLabel {
    pub root: String,
    pub suffix: String,
}

impl PathLabel {
    pub(crate) fn whole(&self) -> String {
        format!("file:{}{}", self.root, self.suffix)
    }

    pub(crate) fn join(&self, path: &str) -> String {
        let root = self.root.trim_end_matches('/');
        if self.root.is_empty() || Path::new(path).is_absolute() {
            format!("file:{path}{}", self.suffix)
        } else {
            format!("file:{root}/{path}{}", self.suffix)
        }
    }
}

pub(crate) fn window_matches(
    lines: Vec<GrepLine>,
    no_matches: String,
    offset: usize,
    head_limit: Option<u32>,
) -> Result<GrepWindow, String> {
    let shape = LineShape {
        matcher: grep_regex::RegexMatcher::new(r"[^\s\S]").map_err(|error| error.to_string())?,
        only_matching: false,
        lines_addressable: true,
        whole_lines: false,
    };
    Ok(window_grep_lines(
        lines,
        no_matches,
        "content",
        true,
        offset,
        head_limit,
        (0, 0),
        &shape,
    ))
}

pub(crate) async fn handle_grep(
    orch: &Orchestrator,
    cwd: &str,
    payload: GrepPayload,
    label: Option<&PathLabel>,
) -> Result<(GrepWindow, Option<&'static str>), String> {
    let search_path = resolve_search_dir(cwd, payload.path.as_deref());
    log::info!(
        "grep called: pattern={}, path={}",
        payload.pattern,
        search_path.display()
    );

    let requested_context = payload.context.is_some()
        || payload.context_alias.is_some()
        || payload.after_context.is_some()
        || payload.before_context.is_some();
    let output_mode = resolve_grep_output_mode(
        payload.output_mode.as_deref(),
        requested_context,
        search_path.is_file(),
    );
    if !matches!(output_mode, "files_with_matches" | "count" | "content") {
        return Err(format!(
            "Invalid output_mode '{}'. Must be 'content', 'files_with_matches', or 'count'.",
            output_mode
        ));
    }

    let output_mode = output_mode.to_string();
    let shape = LineShape::for_payload(&payload)?;
    let walk = begin_walk(orch, &search_path)?;

    let filter = walk.clone();
    let walk_mode = output_mode.clone();
    let walk_payload = payload.clone();
    let result = tokio::time::timeout(
        GREP_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            let limits = GrepWalkLimits::for_payload(&walk_payload);
            grep_collect_tree(walk_payload, &search_path, &walk_mode, filter, limits)
        }),
    )
    .await;

    match result {
        Ok(Ok(Ok(mut tree))) => {
            if let Some(label) = label {
                for line in &mut tree.lines {
                    line.path = label.join(&line.path);
                }
            }
            Ok((
                finish_tree_grep(tree, &payload, &output_mode, &shape),
                walk.notice(),
            ))
        }
        Ok(Ok(Err(e))) => Err(e),
        Ok(Err(e)) => Err(format!("grep task failed: {}", e)),
        Err(_) => Err(format!("grep timed out after {:?}", GREP_TIMEOUT)),
    }
}

struct SearchControl {
    deadline: Instant,
    cancelled: Arc<AtomicBool>,
}

impl SearchControl {
    fn timed_out(&self) -> bool {
        self.cancelled.load(Ordering::Relaxed) || Instant::now() >= self.deadline
    }
}

struct ControlledReader {
    file: std::fs::File,
    control: SearchControl,
}

impl Read for ControlledReader {
    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        if self.control.timed_out() {
            return Err(io::Error::new(
                io::ErrorKind::TimedOut,
                "grep deadline elapsed",
            ));
        }
        self.file.read(buffer)
    }
}

enum GrepSource<'a> {
    Path(&'a Path, &'a HostWalk, SearchControl),
    Bytes(&'a [u8]),
    Reader(Box<dyn Read + 'a>),
}

// WHY: `spawn_blocking` cannot be aborted, so a file scan checks its deadline between
// reads or it outlives the timeout that already reported failure.
fn run_search<S: grep_searcher::Sink>(
    searcher: &mut grep_searcher::Searcher,
    matcher: &GrepMatcher,
    source: GrepSource<'_>,
    sink: S,
) -> Result<(), S::Error> {
    match source {
        GrepSource::Path(path, walk, control) => {
            let file = walk.open(path).map_err(S::Error::error_io)?;
            searcher.search_reader(matcher, ControlledReader { file, control }, sink)
        }
        GrepSource::Bytes(bytes) => searcher.search_slice(matcher, bytes, sink),
        GrepSource::Reader(reader) => searcher.search_reader(matcher, reader, sink),
    }
}

fn build_pattern_matcher(payload: &GrepPayload) -> Result<grep_regex::RegexMatcher, String> {
    let mut builder = grep_regex::RegexMatcherBuilder::new();
    if payload.case_insensitive.unwrap_or(false) {
        builder.case_insensitive(true);
    }
    if payload.multiline.unwrap_or(false) {
        builder.multi_line(true);
        builder.dot_matches_new_line(true);
    }
    builder
        .build(&payload.pattern)
        .map_err(|e| format!("Invalid regex pattern '{}': {}", payload.pattern, e))
}

fn build_grep_matcher(payload: &GrepPayload) -> Result<GrepMatcher, String> {
    let matcher = build_pattern_matcher(payload)?;
    let exclude = match payload.exclude.as_deref() {
        None => None,
        Some("") => return Err(
            "Empty 'exclude' pattern; omit 'exclude' or give the lines to drop from grep's matches"
                .to_string(),
        ),
        Some(exclude) => {
            let mut builder = grep_regex::RegexMatcherBuilder::new();
            builder.case_insensitive(payload.case_insensitive.unwrap_or(false));
            Some(
                builder
                    .build(exclude)
                    .map_err(|e| format!("Invalid exclude pattern '{exclude}': {e}"))?,
            )
        }
    };
    Ok(GrepMatcher { matcher, exclude })
}

#[derive(Clone, Debug)]
pub(crate) struct GrepMatcher {
    matcher: grep_regex::RegexMatcher,
    exclude: Option<grep_regex::RegexMatcher>,
}

impl grep_matcher::Matcher for GrepMatcher {
    type Captures = grep_regex::RegexCaptures;
    type Error = grep_matcher::NoError;

    fn find_at(
        &self,
        haystack: &[u8],
        at: usize,
    ) -> Result<Option<grep_matcher::Match>, Self::Error> {
        let Some(exclude) = &self.exclude else {
            return self.matcher.find_at(haystack, at);
        };
        let mut cursor = at;
        while cursor <= haystack.len() {
            let Some(found) = self.matcher.find_at(haystack, cursor)? else {
                return Ok(None);
            };
            let start = haystack[..found.start()]
                .iter()
                .rposition(|byte| *byte == b'\n')
                .map_or(0, |at| at + 1);
            let tail = if found.end() > found.start() && haystack[found.end() - 1] == b'\n' {
                found.end() - 1
            } else {
                found.end()
            };
            let end = haystack[tail..]
                .iter()
                .position(|byte| *byte == b'\n')
                .map_or(haystack.len(), |at| tail + at);
            let mut excluded = false;
            for line in haystack[start..end].split(|byte| *byte == b'\n') {
                if exclude.is_match(line)? {
                    excluded = true;
                    break;
                }
            }
            if !excluded {
                return Ok(Some(found));
            }
            cursor = if haystack[start..end].contains(&b'\n') {
                found.start() + 1
            } else {
                end + 1
            };
        }
        Ok(None)
    }

    // WHY: grep-searcher trusts a `Confirmed` line without re-checking it, and the inner
    // regex may confirm one. Under `exclude` every hit is only a `Candidate`, so the
    // searcher confirms it through this matcher's exclusion-aware `find_at`.
    fn find_candidate_line(
        &self,
        haystack: &[u8],
    ) -> Result<Option<grep_matcher::LineMatchKind>, Self::Error> {
        match self.exclude {
            None => self.matcher.find_candidate_line(haystack),
            Some(_) => Ok(self
                .find(haystack)?
                .map(|found| grep_matcher::LineMatchKind::Candidate(found.start()))),
        }
    }

    fn new_captures(&self) -> Result<Self::Captures, Self::Error> {
        self.matcher.new_captures()
    }

    fn capture_count(&self) -> usize {
        self.matcher.capture_count()
    }

    fn capture_index(&self, name: &str) -> Option<usize> {
        self.matcher.capture_index(name)
    }

    fn captures_at(
        &self,
        haystack: &[u8],
        at: usize,
        caps: &mut Self::Captures,
    ) -> Result<bool, Self::Error> {
        self.matcher.captures_at(haystack, at, caps)
    }

    fn line_terminator(&self) -> Option<grep_matcher::LineTerminator> {
        self.matcher.line_terminator()
    }

    fn non_matching_bytes(&self) -> Option<&grep_matcher::ByteSet> {
        self.matcher.non_matching_bytes()
    }
}

// WHY: ripgrep's `-m` keeps printing the capped match's after-context, where a
// matching line renders as a match without counting toward the cap.
#[derive(Clone, Copy)]
struct GrepCap {
    max_per_file: usize,
    after_context: u64,
}

impl GrepCap {
    fn new(max_per_file: Option<usize>, after_context: usize) -> Option<Self> {
        max_per_file.map(|max_per_file| Self {
            max_per_file,
            after_context: after_context as u64,
        })
    }
}

pub(crate) fn grep_context_window(payload: &GrepPayload) -> (usize, usize) {
    let combined = payload.context_alias.or(payload.context);
    (
        payload.before_context.or(combined).unwrap_or(0) as usize,
        payload.after_context.or(combined).unwrap_or(0) as usize,
    )
}

fn build_grep_searcher(
    payload: &GrepPayload,
    binary_detection: grep_searcher::BinaryDetection,
) -> grep_searcher::Searcher {
    let mut builder = grep_searcher::SearcherBuilder::new();
    let (before, after) = grep_context_window(payload);
    builder
        .binary_detection(binary_detection)
        .line_number(true)
        .before_context(before)
        .after_context(after);

    if payload.multiline.unwrap_or(false) {
        builder.multi_line(true);
    }

    builder.build()
}

fn grep_collect_into(
    searcher: &mut grep_searcher::Searcher,
    matcher: &GrepMatcher,
    relative: &str,
    source: GrepSource<'_>,
    output_mode: &str,
    cap: Option<GrepCap>,
    lines: &mut Vec<GrepLine>,
) -> Result<(), String> {
    use grep_searcher::Searcher;

    let max_per_file = cap.map(|cap| cap.max_per_file);
    if max_per_file == Some(0) {
        return Ok(());
    }

    fn coordinate(relative: &str, line_number: u64) -> GrepLine {
        GrepLine {
            path: relative.to_string(),
            line_number,
            is_match: true,
            text: String::new(),
        }
    }

    match output_mode {
        "files_with_matches" => {
            let mut first: Option<u64> = None;
            let sink = grep_searcher::sinks::UTF8(|line_number, _| {
                first = Some(line_number);
                Ok(false)
            });
            run_search(searcher, matcher, source, sink).map_err(|error| error.to_string())?;
            if let Some(line_number) = first {
                lines.push(coordinate(relative, line_number));
            }
        }
        "count" => {
            let mut matched: Vec<u64> = Vec::new();
            let sink = grep_searcher::sinks::UTF8(|line_number, _| {
                matched.push(line_number);
                Ok(max_per_file.is_none_or(|max| matched.len() < max))
            });
            run_search(searcher, matcher, source, sink).map_err(|error| error.to_string())?;
            lines.extend(
                matched
                    .into_iter()
                    .map(|line_number| coordinate(relative, line_number)),
            );
        }
        "content" => {
            struct ContentSink<'a> {
                relative: &'a str,
                cap: Option<GrepCap>,
                matched: usize,
                window_end: Option<u64>,
                lines: Vec<GrepLine>,
            }

            impl ContentSink<'_> {
                fn push(&mut self, line_number: u64, is_match: bool, bytes: &[u8]) {
                    self.lines.push(GrepLine {
                        path: self.relative.to_string(),
                        line_number,
                        is_match,
                        text: std::str::from_utf8(bytes)
                            .unwrap_or("")
                            .trim_end_matches('\n')
                            .trim_end_matches('\r')
                            .to_string(),
                    });
                }
            }

            impl grep_searcher::Sink for ContentSink<'_> {
                type Error = std::io::Error;

                fn matched(
                    &mut self,
                    _searcher: &Searcher,
                    mat: &grep_searcher::SinkMatch<'_>,
                ) -> Result<bool, Self::Error> {
                    let line_number = mat.line_number().unwrap_or(0);
                    if let Some(end) = self.window_end {
                        if line_number > end {
                            return Ok(false);
                        }
                        self.push(line_number, true, mat.bytes());
                        return Ok(true);
                    }
                    self.push(line_number, true, mat.bytes());
                    self.matched += 1;
                    let Some(cap) = self.cap.filter(|cap| self.matched >= cap.max_per_file) else {
                        return Ok(true);
                    };
                    self.window_end = Some(line_number + cap.after_context);
                    Ok(cap.after_context > 0)
                }

                fn context(
                    &mut self,
                    _searcher: &Searcher,
                    ctx: &grep_searcher::SinkContext<'_>,
                ) -> Result<bool, Self::Error> {
                    let line_number = ctx.line_number().unwrap_or(0);
                    if self.window_end.is_some_and(|end| line_number > end) {
                        return Ok(false);
                    }
                    self.push(line_number, false, ctx.bytes());
                    Ok(true)
                }
            }

            let mut sink = ContentSink {
                relative,
                cap,
                matched: 0,
                window_end: None,
                lines: Vec::new(),
            };
            run_search(searcher, matcher, source, &mut sink).map_err(|error| error.to_string())?;
            lines.append(&mut sink.lines);
        }
        _ => unreachable!(),
    }
    Ok(())
}

// WHY: `read/summer2026.rs` compares archived bodies against this exact text.
pub fn grep_no_matches_body(pattern: &str, exclude: Option<&str>) -> String {
    match exclude {
        Some(exclude) => {
            format!("No matches found for pattern '{pattern}' (excluding '{exclude}')")
        }
        None => format!("No matches found for pattern '{pattern}'"),
    }
}

fn grep_window_unit(output_mode: &str) -> &'static str {
    match output_mode {
        "content" => "matches",
        _ => "files",
    }
}

// WHY: with `-n=false` a row has no `path:N:` prefix, so only `is_match` tells a match
// from its context, and the window selects before rendering.
#[allow(clippy::too_many_arguments)]
fn window_grep_lines(
    mut lines: Vec<GrepLine>,
    no_matches: String,
    output_mode: &str,
    show_line_numbers: bool,
    offset: usize,
    head_limit: Option<u32>,
    context: (usize, usize),
    shape: &LineShape,
) -> GrepWindow {
    let unit_noun = grep_window_unit(output_mode);
    let content = output_mode == "content";
    let (before, after) = context;

    order_grep_lines(&mut lines);

    let match_count = lines.iter().filter(|line| line.is_match).count();
    let matched_paths: Vec<&str> = {
        let mut paths: Vec<&str> = lines
            .iter()
            .filter(|line| line.is_match && !line.path.is_empty())
            .map(|line| line.path.as_str())
            .collect();
        paths.dedup();
        paths
    };
    let file_count = matched_paths.len();
    let total_units = if content { match_count } else { file_count };
    let match_count = (output_mode != "files_with_matches").then_some(match_count);
    let hits = lines
        .iter()
        .filter(|line| line.is_match)
        .map(|line| (line.path.clone(), line.line_number))
        .collect();

    let kept = select_grep_window(lines, content, offset, head_limit, before, after);
    let shown = if content {
        kept.iter().filter(|line| line.is_match).count()
    } else {
        let mut paths: Vec<&str> = kept
            .iter()
            .filter(|line| line.is_match)
            .map(|line| line.path.as_str())
            .collect();
        paths.dedup();
        paths.len()
    };

    let (kept, windowed) = if content {
        shape_grep_lines(kept, shape, show_line_numbers)
    } else {
        (kept, 0)
    };
    let (body, unit_ends) = render_grep_rows(
        kept,
        output_mode,
        show_line_numbers,
        false,
        before > 0 || after > 0,
    );
    let body = if body.is_empty() {
        no_matches
    } else if windowed > 0 {
        format!(
            "{body}\n{}",
            windowed_lines_note(windowed, shape.lines_addressable)
        )
    } else {
        body
    };

    GrepWindow {
        body,
        match_count,
        file_count,
        shown: (shown < total_units).then_some(shown),
        unit_noun,
        total_units,
        unit_ends,
        hits,
    }
}

// WHY: a minified row must not consume a client's delivery budget, and two radii plus
// a match must fit under the cap or merged windows never merge.
const LONG_LINE_CAP: usize = 400;
const MATCH_WINDOW_RADIUS: usize = 150;
const MAX_WINDOWS_PER_LINE: usize = 4;

pub(crate) struct LineShape {
    matcher: grep_regex::RegexMatcher,
    only_matching: bool,
    lines_addressable: bool,
    whole_lines: bool,
}

impl LineShape {
    fn for_payload(payload: &GrepPayload) -> Result<Self, String> {
        Ok(Self {
            matcher: build_pattern_matcher(payload)?,
            only_matching: payload.only_matching.unwrap_or(false),
            lines_addressable: !payload.lines_unaddressable,
            whole_lines: payload.whole_lines,
        })
    }
}

fn match_spans(matcher: &grep_regex::RegexMatcher, text: &str) -> Vec<(usize, usize)> {
    use grep_matcher::Matcher;
    let mut spans = Vec::new();
    let _ = matcher.find_iter(text.as_bytes(), |found| {
        spans.push((found.start(), found.end()));
        true
    });
    spans
}

fn floor_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while !text.is_char_boundary(index) {
        index -= 1;
    }
    index
}

fn ceil_boundary(text: &str, index: usize) -> usize {
    let mut index = index.min(text.len());
    while !text.is_char_boundary(index) {
        index += 1;
    }
    index
}

fn thousands(count: usize) -> String {
    let digits = count.to_string();
    let mut out = String::with_capacity(digits.len() + digits.len() / 3);
    for (index, digit) in digits.chars().enumerate() {
        if index > 0 && (digits.len() - index).is_multiple_of(3) {
            out.push(',');
        }
        out.push(digit);
    }
    out
}

fn head_window(text: &str, marker: String) -> String {
    let end = floor_boundary(text, 2 * MATCH_WINDOW_RADIUS);
    format!("{}… [{marker}]", &text[..end])
}

fn window_long_line(
    text: &str,
    spans: &[(usize, usize)],
    line_number: u64,
    chars: usize,
) -> String {
    let mut windows: Vec<(usize, usize)> = Vec::new();
    let mut shown = 0;
    for &(start, end) in spans {
        if windows.last().is_some_and(|&(_, high)| end <= high) {
            shown += 1;
            continue;
        }
        let low = floor_boundary(text, start.saturating_sub(MATCH_WINDOW_RADIUS));
        let reach = ceil_boundary(text, end.saturating_add(MATCH_WINDOW_RADIUS));
        match windows.last_mut() {
            Some(last) if low <= last.1 && reach - last.0 <= LONG_LINE_CAP => last.1 = reach,
            _ => {
                if windows.len() == MAX_WINDOWS_PER_LINE {
                    break;
                }
                let low = windows.last().map_or(low, |&(_, high)| low.max(high));
                let high = ceil_boundary(text, reach.min(low + LONG_LINE_CAP));
                windows.push((low, high));
            }
        }
        shown += 1;
    }

    let mut out = String::new();
    let mut cursor = 0;
    for &(low, high) in &windows {
        if low > cursor {
            out.push('…');
        }
        out.push_str(&text[low..high]);
        cursor = high;
    }
    if cursor < text.len() {
        out.push('…');
    }
    let chars = thousands(chars);
    if shown < spans.len() {
        out.push_str(&format!(
            " [line {line_number}: {chars} chars; {shown} of {} occurrences shown]",
            spans.len()
        ));
    } else {
        out.push_str(&format!(" [line {line_number}: {chars} chars, windowed]"));
    }
    out
}

// WHY: `render_grep_lines` dedupes by `(path, line)`, so `only_matching` joins one
// line's fragments into one row.
fn shape_grep_lines(
    mut lines: Vec<GrepLine>,
    shape: &LineShape,
    show_line_numbers: bool,
) -> (Vec<GrepLine>, usize) {
    if shape.only_matching {
        lines.retain(|line| line.is_match);
    }
    let mut windowed = 0;
    for line in &mut lines {
        let number = line.line_number;
        if shape.only_matching {
            let separator = if show_line_numbers {
                format!("\n{number}:")
            } else {
                "\n".to_string()
            };
            let fragments: Vec<String> = match_spans(&shape.matcher, &line.text)
                .into_iter()
                .filter(|(start, end)| end > start)
                .map(|(start, end)| {
                    let fragment = &line.text[start..end];
                    let chars = fragment.chars().count();
                    if !shape.whole_lines && chars > LONG_LINE_CAP {
                        windowed += 1;
                        head_window(
                            fragment,
                            format!(
                                "match on line {number}: {} chars, windowed",
                                thousands(chars)
                            ),
                        )
                    } else {
                        fragment.to_string()
                    }
                })
                .collect();
            line.text = fragments.join(&separator);
            continue;
        }
        if shape.whole_lines || line.text.len() <= LONG_LINE_CAP {
            continue;
        }
        let chars = line.text.chars().count();
        if chars <= LONG_LINE_CAP {
            continue;
        }
        windowed += 1;
        let spans = if line.is_match {
            match_spans(&shape.matcher, &line.text)
        } else {
            Vec::new()
        };
        line.text = if spans.is_empty() {
            head_window(
                &line.text,
                format!("line {number}: {} chars, windowed", thousands(chars)),
            )
        } else {
            window_long_line(&line.text, &spans, number, chars)
        };
    }
    (lines, windowed)
}

fn windowed_lines_note(windowed: usize, lines_addressable: bool) -> String {
    let rows = if windowed == 1 {
        "1 long row was".to_string()
    } else {
        format!("{windowed} long rows were")
    };
    if lines_addressable {
        format!(
            "[{rows} windowed around matches; to see a line whole, read its target without grep at `offset=<line-1>&limit=1`]"
        )
    } else {
        format!(
            "[{rows} windowed around matches; this target's `offset`/`limit` page its records, not lines, so a whole line cannot be re-read by number: narrow the pattern or add `only_matching`]"
        )
    }
}

fn select_grep_window(
    lines: Vec<GrepLine>,
    content: bool,
    offset: usize,
    head_limit: Option<u32>,
    before: usize,
    after: usize,
) -> Vec<GrepLine> {
    let limit = head_limit.map(|limit| limit as usize);
    let take = |total: usize| -> std::ops::Range<usize> {
        let start = offset.min(total);
        let end = limit.map_or(total, |limit| (start + limit).min(total));
        start..end
    };

    if !content {
        let mut paths: Vec<&str> = lines
            .iter()
            .filter(|line| line.is_match)
            .map(|line| line.path.as_str())
            .collect();
        paths.dedup();
        let kept: std::collections::HashSet<&str> =
            paths[take(paths.len())].iter().copied().collect();
        let kept: std::collections::HashSet<String> =
            kept.into_iter().map(ToOwned::to_owned).collect();
        return lines
            .into_iter()
            .filter(|line| kept.contains(&line.path))
            .collect();
    }

    let selected: Vec<(String, u64)> = {
        let matches: Vec<(String, u64)> = lines
            .iter()
            .filter(|line| line.is_match)
            .map(|line| (line.path.clone(), line.line_number))
            .collect();
        let window = take(matches.len());
        matches[window].to_vec()
    };
    let mut spans: std::collections::HashMap<&str, Vec<u64>> = std::collections::HashMap::new();
    for (path, line_number) in &selected {
        spans.entry(path.as_str()).or_default().push(*line_number);
    }

    lines
        .iter()
        .filter(|line| {
            spans.get(line.path.as_str()).is_some_and(|matched| {
                let low = line.line_number.saturating_sub(after as u64);
                let high = line.line_number.saturating_add(before as u64);
                let start = matched.partition_point(|number| *number < low);
                matched.get(start).is_some_and(|number| *number <= high)
            })
        })
        .cloned()
        .collect()
}

pub(crate) fn render_single_file_grep(
    bytes: &[u8],
    label: &str,
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    window_single_file_grep(collect_single_file_grep(bytes, label, payload)?, payload)
}

fn window_single_file_grep(
    collected: Vec<GrepLine>,
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    let output_mode = payload.output_mode.as_deref().unwrap_or("content");
    let show_line_numbers = payload.line_numbers.unwrap_or(true);
    let offset = payload.offset.unwrap_or(0) as usize;
    let head_limit = payload.head_limit;

    Ok(window_grep_lines(
        collected,
        payload.no_matches_body(),
        output_mode,
        show_line_numbers,
        offset,
        head_limit,
        grep_context_window(payload),
        &LineShape::for_payload(payload)?,
    ))
}

// WHY: `read/summer2026.rs` decodes archived reads through this collector, so its
// collection must equal the live single-file read.
pub(crate) fn collect_single_file_grep(
    bytes: &[u8],
    label: &str,
    payload: &GrepPayload,
) -> Result<Vec<GrepLine>, String> {
    collect_grep_bytes(
        bytes,
        label,
        payload,
        grep_searcher::BinaryDetection::quit(0),
    )
}

fn single_source_output_mode(payload: &GrepPayload) -> Result<&str, String> {
    let output_mode = payload.output_mode.as_deref().unwrap_or("content");
    if !matches!(output_mode, "files_with_matches" | "count" | "content") {
        return Err(format!(
            "Invalid output_mode '{}'. Must be 'content', 'files_with_matches', or 'count'.",
            output_mode
        ));
    }
    Ok(output_mode)
}

fn collect_grep_bytes(
    bytes: &[u8],
    label: &str,
    payload: &GrepPayload,
    binary_detection: grep_searcher::BinaryDetection,
) -> Result<Vec<GrepLine>, String> {
    let output_mode = single_source_output_mode(payload)?;
    let matcher = build_grep_matcher(payload)?;
    let mut searcher = build_grep_searcher(payload, binary_detection);
    let mut collected: Vec<GrepLine> = Vec::new();
    let collect_mode = match (payload.line_window, output_mode) {
        (Some(_), "files_with_matches") => "count",
        _ => output_mode,
    };
    grep_collect_into(
        &mut searcher,
        &matcher,
        label,
        GrepSource::Bytes(bytes),
        collect_mode,
        None,
        &mut collected,
    )?;
    if let Some((offset, limit)) = payload.line_window {
        let total = bytes.split(|byte| *byte == b'\n').count()
            - usize::from(bytes.ends_with(b"\n") || bytes.is_empty());
        let start = if offset < 0 {
            total.saturating_sub(offset.unsigned_abs() as usize)
        } else {
            (offset as usize).min(total)
        };
        let end = limit.map_or(total, |limit| start.saturating_add(limit).min(total));
        collected.retain(|line| {
            let number = line.line_number as usize;
            number > start && number <= end
        });
    }
    Ok(collected)
}

fn grep_query_value<'a>(params: &'a [QueryParam], key: &str) -> Option<&'a str> {
    params
        .iter()
        .rev()
        .find(|param| param.key == key)
        .map(|param| param.value.as_str())
}

fn grep_opt_u32(value: Option<&str>, key: &str) -> Result<Option<u32>, String> {
    value
        .map(|value| {
            value
                .parse::<u32>()
                .map_err(|_| format!("Invalid integer for query parameter '{key}': {value}"))
        })
        .transpose()
}

fn grep_opt_bool(value: Option<&str>, key: &str) -> Result<Option<bool>, String> {
    cairn_common::query::parse_flag(value, key)
}

pub(crate) fn build_grep_payload(
    params: &[QueryParam],
    pattern: String,
    glob: Option<String>,
    file_type: Option<String>,
    output_mode: Option<String>,
    offset: Option<u32>,
    head_limit_fallback: Option<u32>,
) -> Result<GrepPayload, String> {
    Ok(GrepPayload {
        pattern,
        path: None,
        glob,
        file_type,
        output_mode,
        context: grep_opt_u32(grep_query_value(params, "context"), "context")?,
        after_context: grep_opt_u32(grep_query_value(params, "-A"), "-A")?,
        before_context: grep_opt_u32(grep_query_value(params, "-B"), "-B")?,
        context_alias: grep_opt_u32(grep_query_value(params, "-C"), "-C")?,
        case_insensitive: grep_opt_bool(grep_query_value(params, "-i"), "-i")?,
        line_numbers: grep_opt_bool(grep_query_value(params, "-n"), "-n")?,
        head_limit: grep_opt_u32(grep_query_value(params, "head_limit"), "head_limit")?
            .or(head_limit_fallback),
        offset: match offset {
            Some(offset) => Some(offset),
            None => grep_opt_u32(grep_query_value(params, "head_offset"), "head_offset")?,
        },
        multiline: grep_opt_bool(grep_query_value(params, "multiline"), "multiline")?,
        line_window: None,
        only_matching: grep_opt_bool(grep_query_value(params, "only_matching"), "only_matching")?,
        lines_unaddressable: false,
        whole_lines: false,
        exclude: match grep_query_value(params, "exclude") {
            Some("") => {
                return Err(
                    "Empty 'exclude' pattern; omit 'exclude' or give the lines to drop from grep's matches"
                        .to_string(),
                )
            }
            exclude => exclude.map(str::to_string),
        },
    })
}

pub(crate) fn body_grep_payload(
    params: &[QueryParam],
    allow_glob: bool,
) -> Result<Option<GrepPayload>, String> {
    body_grep_payload_with(params, allow_glob, false)
}

pub fn body_grep_payload_with(
    params: &[QueryParam],
    allow_glob: bool,
    renderer_pages: bool,
) -> Result<Option<GrepPayload>, String> {
    let Some(pattern) = grep_query_value(params, "grep") else {
        return Ok(None);
    };
    if pattern.is_empty() {
        return Err(
            "Empty 'grep' pattern; omit 'grep' for a plain read or provide a search pattern"
                .to_string(),
        );
    }
    let line_window = match (renderer_pages, grep_query_value(params, "offset")) {
        (false, Some(offset)) => {
            let offset = offset
                .parse::<i64>()
                .map_err(|_| format!("Invalid integer for query parameter 'offset': {offset}"))?;
            let limit = grep_opt_u32(grep_query_value(params, "limit"), "limit")?;
            Some((offset, limit.map(|limit| limit as usize)))
        }
        _ => None,
    };
    if !allow_glob && grep_query_value(params, "glob").is_some() {
        return Err("'glob' selects files within a tree and does not apply to a single rendered body; grep filters the produced text directly".to_string());
    }
    if grep_query_value(params, "type").is_some() {
        return Err(
            "'type' selects files within a tree and does not apply to a single rendered body"
                .to_string(),
        );
    }
    let output_mode = match grep_query_value(params, "output_mode") {
        None | Some("content") => "content",
        Some("files_with_matches" | "count") => "count",
        Some(other) => {
            return Err(format!(
                "Invalid output_mode '{}'. A single-body grep renders 'content' or a 'count'.",
                other
            ))
        }
    };
    let head_limit_fallback = if renderer_pages || line_window.is_some() {
        None
    } else {
        grep_opt_u32(grep_query_value(params, "limit"), "limit")?
    };
    let mut payload = build_grep_payload(
        params,
        pattern.to_string(),
        None,
        None,
        Some(output_mode.to_string()),
        None,
        head_limit_fallback,
    )?;
    payload.line_window = line_window;
    payload.lines_unaddressable = renderer_pages;
    Ok(Some(payload))
}

pub fn grep_materialized_body(body: &str, payload: &GrepPayload) -> Result<GrepWindow, String> {
    let collected = collect_grep_bytes(
        body.as_bytes(),
        "",
        payload,
        grep_searcher::BinaryDetection::none(),
    )?;
    window_single_file_grep(collected, payload)
}

pub fn grep_reader<'a>(
    reader: impl Read + 'a,
    payload: &GrepPayload,
) -> Result<GrepWindow, String> {
    if payload.line_window.is_some() {
        return Err(
            "A streamed grep searches its whole source; offset/limit cannot choose its lines"
                .to_string(),
        );
    }
    let output_mode = single_source_output_mode(payload)?;
    let matcher = build_grep_matcher(payload)?;
    let mut searcher = build_grep_searcher(payload, grep_searcher::BinaryDetection::none());
    let mut collected: Vec<GrepLine> = Vec::new();
    grep_collect_into(
        &mut searcher,
        &matcher,
        "",
        GrepSource::Reader(Box::new(reader)),
        output_mode,
        None,
        &mut collected,
    )?;
    window_single_file_grep(collected, payload)
}

#[derive(Clone)]
pub(crate) struct GrepWalkLimits {
    pub globs: Vec<String>,
    pub max_per_file: Option<usize>,
    pub timeout: Duration,
    pub cancelled: Arc<AtomicBool>,
}

impl GrepWalkLimits {
    fn for_payload(payload: &GrepPayload) -> Self {
        Self {
            globs: payload.glob.clone().into_iter().collect(),
            max_per_file: None,
            timeout: GREP_TIMEOUT,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

#[cfg(test)]
fn floorless_walk(root: &Path, deny_read: Vec<PathBuf>) -> HostWalk {
    let floor = cairn_sandbox::OperatorCredentialFloor::new(None, []);
    let guard = cairn_sandbox::read_guard::ReadGuard::new(floor);
    HostWalk::begin(Arc::new(guard), deny_read, root).unwrap()
}

#[cfg(test)]
pub(crate) fn grep_search(
    payload: GrepPayload,
    search_path: &Path,
    output_mode: &str,
    show_line_numbers: bool,
    deny_read: Vec<PathBuf>,
) -> Result<String, String> {
    let limits = GrepWalkLimits::for_payload(&payload);
    grep_search_with_limits(
        payload,
        search_path,
        output_mode,
        show_line_numbers,
        deny_read,
        limits,
    )
}

fn build_walk_overrides(
    root: &Path,
    globs: &[String],
) -> Result<Option<ignore::overrides::Override>, String> {
    if globs.is_empty() {
        return Ok(None);
    }
    let mut overrides = ignore::overrides::OverrideBuilder::new(root);
    for glob in globs {
        overrides
            .add(glob)
            .map_err(|error| format!("Invalid glob '{}': {}", glob, error))?;
    }
    overrides
        .build()
        .map(Some)
        .map_err(|error| format!("Failed to build glob override: {}", error))
}

fn build_walk_types(file_type: Option<&str>) -> Result<Option<ignore::types::Types>, String> {
    let Some(file_type) = file_type else {
        return Ok(None);
    };
    let mut types = ignore::types::TypesBuilder::new();
    types.add_defaults();
    types
        .select(file_type)
        .build()
        .map(Some)
        .map_err(|error| format!("Invalid file type '{}': {}", file_type, error))
}

#[cfg(test)]
fn grep_search_with_limits(
    payload: GrepPayload,
    search_path: &Path,
    output_mode: &str,
    show_line_numbers: bool,
    deny_read: Vec<PathBuf>,
    limits: GrepWalkLimits,
) -> Result<String, String> {
    let (before, after) = grep_context_window(&payload);
    let walk = floorless_walk(search_path, deny_read);
    let tree = grep_collect_tree(payload, search_path, output_mode, walk, limits)?;
    Ok(cairn_symbols::search_util::render_grep_lines(
        tree.lines,
        output_mode,
        show_line_numbers,
        false,
        before > 0 || after > 0,
    ))
}

fn grep_collect_tree(
    payload: GrepPayload,
    search_path: &Path,
    output_mode: &str,
    walk: HostWalk,
    limits: GrepWalkLimits,
) -> Result<CollectedTree, String> {
    use ignore::WalkBuilder;

    let matcher = build_grep_matcher(&payload)?;

    let is_file = search_path.is_file();
    let walk_root = if is_file {
        search_path.parent().unwrap_or(search_path)
    } else {
        search_path
    };

    let mut walker_builder = WalkBuilder::new(if is_file { search_path } else { walk_root });
    let filter = walk.clone();
    walker_builder
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .filter_entry(move |entry| filter.admits(entry.path()));

    if let Some(types) = build_walk_types(payload.file_type.as_deref())? {
        walker_builder.types(types);
    }

    if let Some(overrides) = build_walk_overrides(walk_root, &limits.globs)? {
        walker_builder.overrides(overrides);
    }

    let mut searcher = build_grep_searcher(&payload, grep_searcher::BinaryDetection::quit(0));
    let (_, after) = grep_context_window(&payload);
    let cap = GrepCap::new(limits.max_per_file, after);

    let base_path = if is_file {
        search_path.parent().unwrap_or(search_path)
    } else {
        search_path
    };

    let mut tree = CollectedTree::default();
    let timeout = limits.timeout;
    let deadline = Instant::now() + timeout;

    for entry in walker_builder.build() {
        if limits.cancelled.load(Ordering::Relaxed) || Instant::now() >= deadline {
            log::warn!("grep walk timed out after {timeout:?}");
            return Err(format!("grep timed out after {timeout:?}"));
        }

        let entry = match entry {
            Ok(e) => e,
            Err(_) => continue,
        };

        // WHY: `File::open` on a FIFO blocks before the deadline reader can see
        // cancellation, so only regular files are searched.
        if entry.file_type().is_none_or(|ft| !ft.is_file()) {
            continue;
        }

        tree.files_selected += 1;
        let path = entry.path().to_path_buf();
        let relative = path
            .strip_prefix(base_path)
            .unwrap_or(&path)
            .to_string_lossy()
            .to_string();

        let control = SearchControl {
            deadline,
            cancelled: limits.cancelled.clone(),
        };
        if let Err(error) = grep_collect_into(
            &mut searcher,
            &matcher,
            &relative,
            GrepSource::Path(&path, &walk, control),
            output_mode,
            cap,
            &mut tree.lines,
        ) {
            if limits.cancelled.load(Ordering::Relaxed)
                || Instant::now() >= deadline
                || error.contains("deadline elapsed")
            {
                return Err(format!("grep timed out after {timeout:?}"));
            }
            return Err(error);
        }
    }

    Ok(tree)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn grep_deadline_is_failure_not_partial_success() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("match.txt"), "needle\n").unwrap();
        let payload = GrepPayload {
            pattern: "needle".to_string(),
            path: None,
            glob: None,
            file_type: None,
            output_mode: Some("content".to_string()),
            context: None,
            after_context: None,
            before_context: None,
            context_alias: None,
            case_insensitive: Some(false),
            line_numbers: Some(true),
            head_limit: None,
            offset: None,
            multiline: Some(false),
            line_window: None,
            only_matching: None,
            exclude: None,
            lines_unaddressable: false,
            whole_lines: false,
        };

        let result = grep_search_with_limits(
            payload,
            dir.path(),
            "content",
            true,
            Vec::new(),
            GrepWalkLimits {
                globs: Vec::new(),
                max_per_file: None,
                timeout: Duration::ZERO,
                cancelled: Arc::new(AtomicBool::new(false)),
            },
        );
        assert!(matches!(result, Err(error) if error.starts_with("grep timed out after")));
    }

    #[test]
    fn controlled_reader_stops_after_cancellation() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("large.txt");
        std::fs::write(&path, vec![b'x'; 128 * 1024]).unwrap();
        let cancelled = Arc::new(AtomicBool::new(false));
        let mut reader = ControlledReader {
            file: std::fs::File::open(path).unwrap(),
            control: SearchControl {
                deadline: Instant::now() + Duration::from_secs(60),
                cancelled: cancelled.clone(),
            },
        };
        let mut buffer = [0_u8; 4096];
        assert!(reader.read(&mut buffer).unwrap() > 0);
        cancelled.store(true, Ordering::Relaxed);
        let error = reader.read(&mut buffer).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::TimedOut);
    }

    #[cfg(unix)]
    #[test]
    fn grep_skips_fifo_and_worker_terminates() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("match.txt"), "needle\n").unwrap();
        let fifo = dir.path().join("blocked.fifo");
        let status = std::process::Command::new("mkfifo")
            .arg(&fifo)
            .status()
            .unwrap();
        assert!(status.success());

        let root = dir.path().to_path_buf();
        let (send, receive) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let payload = GrepPayload {
                pattern: "needle".to_string(),
                path: None,
                glob: None,
                file_type: None,
                output_mode: Some("content".to_string()),
                context: None,
                after_context: None,
                before_context: None,
                context_alias: None,
                case_insensitive: Some(false),
                line_numbers: Some(true),
                head_limit: None,
                offset: None,
                multiline: Some(false),
                line_window: None,
                only_matching: None,
                exclude: None,
                lines_unaddressable: false,
                whole_lines: false,
            };
            let result = grep_search_with_limits(
                payload,
                &root,
                "content",
                true,
                Vec::new(),
                GrepWalkLimits {
                    globs: Vec::new(),
                    max_per_file: None,
                    timeout: Duration::from_secs(1),
                    cancelled: Arc::new(AtomicBool::new(false)),
                },
            );
            let _ = send.send(result);
        });

        let result = receive
            .recv_timeout(Duration::from_secs(2))
            .expect("virtual search worker must not block opening a FIFO")
            .unwrap();
        assert!(result.contains("match.txt\n1:needle"), "{result}");
    }

    fn qp(key: &str, value: &str) -> QueryParam {
        QueryParam {
            key: key.to_string(),
            value: value.to_string(),
        }
    }

    #[test]
    fn body_grep_payload_rejects_invalid_combinations() {
        assert!(body_grep_payload(&[qp("grep", "")], false).is_err());
        assert!(body_grep_payload(&[qp("grep", "x"), qp("type", "rust")], false).is_err());
        assert!(body_grep_payload(&[qp("grep", "x"), qp("glob", "*.rs")], false).is_err());
        assert!(
            body_grep_payload(&[qp("grep", "x"), qp("glob", "*.rs")], true)
                .unwrap()
                .is_some()
        );
    }

    #[test]
    fn a_body_grep_searches_the_offset_window_and_counts_on_request() {
        let body = "needle one\nhay\nneedle three\nhay\nneedle five\n";
        let payload = body_grep_payload(
            &[qp("grep", "needle"), qp("offset", "1"), qp("limit", "3")],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(payload.line_window, Some((1, Some(3))));
        assert_eq!(payload.head_limit, None, "limit sizes the window");
        let window = grep_materialized_body(body, &payload).unwrap();
        assert_eq!(window.body, "3:needle three");

        let tail = body_grep_payload(&[qp("grep", "needle"), qp("offset", "-1")], false)
            .unwrap()
            .unwrap();
        assert_eq!(
            grep_materialized_body(body, &tail).unwrap().body,
            "5:needle five"
        );

        for mode in ["count", "files_with_matches"] {
            let counted =
                body_grep_payload(&[qp("grep", "needle"), qp("output_mode", mode)], false)
                    .unwrap()
                    .unwrap();
            assert_eq!(grep_materialized_body(body, &counted).unwrap().body, "3");
        }
    }

    #[test]
    fn a_windowed_files_with_matches_finds_a_match_after_an_excluded_one() {
        let body: String = (1..=30)
            .map(|i| {
                if i == 1 || i == 20 {
                    "needle".to_string()
                } else {
                    format!("hay {i}")
                }
            })
            .collect::<Vec<_>>()
            .join("\n");
        let mut payload = grep_payload("needle");
        payload.output_mode = Some("files_with_matches".to_string());
        payload.line_window = Some((10, Some(20)));
        let window = render_single_file_grep(body.as_bytes(), "x", &payload).unwrap();
        assert_eq!(window.body, "x", "line 20 matches inside lines 11-30");
        payload.line_window = Some((1, Some(5)));
        let window = render_single_file_grep(body.as_bytes(), "x", &payload).unwrap();
        assert_ne!(window.body, "x", "no match inside lines 2-6");
    }

    #[test]
    fn body_grep_payload_leaves_a_self_paging_resources_keys_to_it() {
        let payload = body_grep_payload_with(
            &[qp("grep", "x"), qp("offset", "2"), qp("limit", "7")],
            false,
            true,
        )
        .unwrap()
        .unwrap();
        assert_eq!(payload.head_limit, None);
        assert_eq!(payload.offset, None);
        let payload = body_grep_payload_with(
            &[qp("grep", "x"), qp("limit", "7"), qp("head_limit", "3")],
            false,
            true,
        )
        .unwrap()
        .unwrap();
        assert_eq!(payload.head_limit, Some(3));
    }

    #[test]
    fn body_grep_payload_aliases_limit_and_defaults_to_content() {
        let payload = body_grep_payload(&[qp("grep", "x"), qp("limit", "7")], false)
            .unwrap()
            .unwrap();
        assert_eq!(payload.head_limit, Some(7));
        assert_eq!(payload.output_mode.as_deref(), Some("content"));
        let payload = body_grep_payload(
            &[qp("grep", "x"), qp("limit", "7"), qp("head_limit", "3")],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(payload.head_limit, Some(3));
    }

    #[test]
    fn grep_materialized_body_drops_path_and_counts_matches() {
        let body = "\0alpha\nneedle one\ngamma\nneedle two\n\0";
        let payload = body_grep_payload(&[qp("grep", "needle")], false)
            .unwrap()
            .unwrap();
        assert_eq!(
            render_single_file_grep(body.as_bytes(), "binary", &payload)
                .unwrap()
                .match_count,
            Some(0)
        );
        let window = grep_materialized_body(body, &payload).unwrap();
        let rendered = window.body;
        assert_eq!(window.match_count, Some(2));
        assert_eq!(window.shown, None);
        assert!(rendered.contains("2:needle one"), "{rendered}");
        assert!(rendered.contains("4:needle two"), "{rendered}");
        assert!(!rendered.contains(":2:"), "no path prefix: {rendered}");

        let payload = body_grep_payload(&[qp("grep", "zzz")], false)
            .unwrap()
            .unwrap();
        let window = grep_materialized_body(body, &payload).unwrap();
        assert_eq!(window.match_count, Some(0));

        let mut invalid = payload.clone();
        invalid.pattern = "(unclosed".to_string();
        grep_materialized_body(body, &invalid).unwrap_err();

        let versions: Vec<String> = (0..200)
            .map(|i| {
                format!(
                    r#"{{"num":"0.{i}.0","license":"MIT","pad":"{}"}}"#,
                    "x".repeat(100)
                )
            })
            .collect();
        let json = format!(r#"{{"versions":[{}]}}"#, versions.join(","));
        let body = format!("preamble\n{json}\n");
        let license = [qp("grep", r#""license":"[^"]*""#), qp("head_limit", "4")];
        let payload = body_grep_payload(&license, false).unwrap().unwrap();
        let window = grep_materialized_body(&body, &payload).unwrap();
        assert_eq!(
            window.match_count,
            Some(1),
            "windowing never changes counts"
        );
        assert_eq!(window.shown, None);
        assert!(window.body.len() < 2_000, "{}", window.body);
        assert!(
            window
                .body
                .starts_with(r#"2:{"versions":[{"num":"0.0.0","license":"MIT""#),
            "{}",
            window.body
        );
        assert!(
            window.body.contains("of 200 occurrences shown]"),
            "{}",
            window.body
        );
        assert!(
            window
                .body
                .ends_with("read its target without grep at `offset=<line-1>&limit=1`]"),
            "{}",
            window.body
        );
        let payload = body_grep_payload(&[qp("grep", "preamble"), qp("-A", "1")], false)
            .unwrap()
            .unwrap();
        let rendered = grep_materialized_body(&body, &payload).unwrap().body;
        assert!(
            rendered.starts_with("1:preamble\n2-{\"versions\""),
            "{rendered}"
        );
        let chars = super::thousands(json.chars().count());
        assert!(
            rendered.contains(&format!("… [line 2: {chars} chars, windowed]")),
            "{rendered}"
        );
        let mut whole = payload.clone();
        whole.whole_lines = true;
        assert_eq!(
            grep_materialized_body(&body, &whole).unwrap().body,
            format!("1:preamble\n2-{json}")
        );

        let mut extract = license.to_vec();
        extract.push(qp("only_matching", ""));
        let payload = body_grep_payload(&extract, false).unwrap().unwrap();
        let window = grep_materialized_body(&body, &payload).unwrap();
        assert_eq!(window.match_count, Some(1));
        let rows: Vec<&str> = window.body.lines().collect();
        assert_eq!(rows.len(), 200, "{}", window.body);
        assert!(
            rows.iter().all(|row| *row == r#"2:"license":"MIT""#),
            "{}",
            window.body
        );
        for (value, expected) in [
            ("true", Some(true)),
            ("1", Some(true)),
            ("false", Some(false)),
            ("0", Some(false)),
        ] {
            let mut params = license.to_vec();
            params.push(qp("only_matching", value));
            let payload = body_grep_payload(&params, false).unwrap().unwrap();
            assert_eq!(payload.only_matching, expected, "{value}");
        }
        extract.push(qp("only_matching", "maybe"));
        let error = body_grep_payload(&extract, false).unwrap_err();
        assert!(error.contains("`only_matching=true|false|1|0`"), "{error}");

        let payload = body_grep_payload_with(&license, false, true)
            .unwrap()
            .unwrap();
        let rendered = grep_materialized_body(&body, &payload).unwrap().body;
        assert!(
            rendered.contains("page its records, not lines"),
            "{rendered}"
        );
    }

    #[test]
    fn grep_directory_with_context_returns_content_lines() {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("ctx.txt");
        std::fs::write(&file, "alpha\nbeta\nNEEDLE\ngamma\ndelta\n").unwrap();

        let mode = resolve_grep_output_mode(None, true, false);
        assert_eq!(mode, "content");

        let payload = GrepPayload {
            pattern: "NEEDLE".to_string(),
            path: Some(dir.path().display().to_string()),
            glob: None,
            file_type: None,
            output_mode: None,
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

        let output = grep_search(payload, dir.path(), mode, true, Vec::new()).unwrap();
        assert_eq!(output, "ctx.txt\n2-beta\n3:NEEDLE\n4-gamma");
    }

    fn grep_payload(pattern: &str) -> GrepPayload {
        GrepPayload {
            pattern: pattern.to_string(),
            path: None,
            glob: None,
            file_type: None,
            output_mode: None,
            context: None,
            after_context: None,
            before_context: None,
            context_alias: None,
            case_insensitive: None,
            line_numbers: None,
            head_limit: None,
            offset: None,
            multiline: None,
            line_window: None,
            only_matching: None,
            exclude: None,
            lines_unaddressable: false,
            whole_lines: false,
        }
    }

    fn excluding(pattern: &str, exclude: &str) -> GrepPayload {
        let mut payload = grep_payload(pattern);
        payload.output_mode = Some("content".to_string());
        payload.exclude = Some(exclude.to_string());
        payload
    }

    const EXCLUDE_BODY: &str =
        "keep one\nkeep noise two\nkeep three\nKEEP NOISE four\nkeep five\ndrop\nkeep six\n";

    #[test]
    fn exclude_removes_lines_before_counts_and_the_window() {
        let payload = excluding("keep", "noise");
        let window = grep_materialized_body(EXCLUDE_BODY, &payload).unwrap();
        assert_eq!(
            window.body,
            "1:keep one\n3:keep three\n5:keep five\n7:keep six"
        );
        assert_eq!(window.match_count, Some(4));

        let mut paged = payload.clone();
        paged.head_limit = Some(2);
        paged.offset = Some(2);
        let window = grep_materialized_body(EXCLUDE_BODY, &paged).unwrap();
        assert_eq!(window.body, "5:keep five\n7:keep six");
        assert_eq!((window.total_units, window.shown), (4, Some(2)));
        paged.offset = Some(0);
        let first = grep_materialized_body(EXCLUDE_BODY, &paged).unwrap();
        assert_eq!(first.body, "1:keep one\n3:keep three");

        let mut counted = payload.clone();
        counted.output_mode = Some("count".to_string());
        assert_eq!(
            grep_materialized_body(EXCLUDE_BODY, &counted).unwrap().body,
            "4"
        );

        let mut folded = excluding("keep", "NOISE");
        folded.case_insensitive = Some(true);
        let window = grep_materialized_body(EXCLUDE_BODY, &folded).unwrap();
        assert_eq!(window.match_count, Some(4), "{}", window.body);
        assert!(
            !window.body.to_lowercase().contains("noise"),
            "{}",
            window.body
        );

        for payload in [&payload, &paged, &counted, &folded] {
            assert_eq!(
                grep_reader(EXCLUDE_BODY.as_bytes(), payload).unwrap(),
                grep_materialized_body(EXCLUDE_BODY, payload).unwrap()
            );
        }

        let none = grep_materialized_body("keep noise\n", &payload).unwrap();
        assert_eq!(
            none.body,
            "No matches found for pattern 'keep' (excluding 'noise')"
        );
    }

    #[test]
    fn an_excluded_line_can_show_as_context_never_as_a_match() {
        let mut payload = excluding("keep", "noise");
        payload.context_alias = Some(1);
        payload.head_limit = Some(1);
        payload.offset = Some(1);
        let window = grep_materialized_body(EXCLUDE_BODY, &payload).unwrap();
        assert_eq!(
            window.body,
            "2-keep noise two\n3:keep three\n4-KEEP NOISE four"
        );
    }

    #[test]
    fn a_multiline_match_touching_an_excluded_line_is_dropped() {
        let body = "start\nnoise\nend\nstart\nclean\nend\n";
        let mut payload = excluding("start\\n\\w+\\nend", "noise");
        payload.multiline = Some(true);
        let window = grep_materialized_body(body, &payload).unwrap();
        assert!(window.body.contains("clean"), "{}", window.body);
        assert!(!window.body.contains("noise"), "{}", window.body);

        let mut anchored = excluding("A\\nB", "^B");
        anchored.multiline = Some(true);
        let window = grep_materialized_body("A\nB\n", &anchored).unwrap();
        assert_eq!(window.match_count, Some(0), "{}", window.body);

        let mut overlapping = excluding("A\\nB|B\\nC", "^A");
        overlapping.multiline = Some(true);
        let window = grep_materialized_body("A\nB\nC\n", &overlapping).unwrap();
        assert!(window.match_count.unwrap_or(0) > 0, "{}", window.body);
        assert!(
            window.body.contains("C") && !window.body.contains(":A"),
            "{}",
            window.body
        );
    }

    #[test]
    fn a_bad_or_empty_exclude_is_refused_by_name() {
        let bad = grep_materialized_body("x\n", &excluding("x", "(")).unwrap_err();
        assert!(bad.contains("Invalid exclude pattern '('"), "{bad}");
        let empty = body_grep_payload(&[qp("grep", "x"), qp("exclude", "")], false).unwrap_err();
        assert!(empty.contains("'exclude'"), "{empty}");
        let parsed = body_grep_payload(&[qp("grep", "x"), qp("exclude", "y")], false)
            .unwrap()
            .unwrap();
        assert_eq!(parsed.exclude.as_deref(), Some("y"));
    }

    #[test]
    fn a_tree_grep_drops_files_whose_matches_are_all_excluded() {
        let files = vec![
            ("a.rs".to_string(), b"hit noise\n".to_vec()),
            ("b.rs".to_string(), b"hit noise\nhit\n".to_vec()),
            ("c.rs".to_string(), b"hit\n".to_vec()),
        ];
        let mut payload = grep_payload("hit");
        payload.exclude = Some("noise".to_string());
        assert_eq!(
            render_tree_grep(&files, &payload).unwrap().body,
            "b.rs\nc.rs"
        );
        payload.output_mode = Some("count".to_string());
        assert_eq!(
            render_tree_grep(&files, &payload).unwrap().body,
            "b.rs:1\nc.rs:1"
        );

        payload.output_mode = Some("content".to_string());
        let dir = tempfile::tempdir().unwrap();
        for (name, bytes) in &files {
            std::fs::write(dir.path().join(name), bytes).unwrap();
        }
        let walked = grep_search(payload.clone(), dir.path(), "content", true, Vec::new()).unwrap();
        assert_eq!(walked, render_tree_grep(&files, &payload).unwrap().body);
        assert!(!walked.contains("noise"), "{walked}");
    }

    fn fs_single_file_grep(
        content: &str,
        label: &str,
        payload: &GrepPayload,
    ) -> Result<GrepWindow, String> {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join(label);
        std::fs::write(&file, content).unwrap();

        let requested_context = payload.context.is_some()
            || payload.context_alias.is_some()
            || payload.after_context.is_some()
            || payload.before_context.is_some();
        let mode = resolve_grep_output_mode(
            payload.output_mode.as_deref(),
            requested_context,
            file.is_file(),
        )
        .to_string();
        let show = payload.line_numbers.unwrap_or(true);
        let offset = payload.offset.unwrap_or(0) as usize;
        let limits = GrepWalkLimits::for_payload(payload);
        let walk = floorless_walk(&file, Vec::new());
        let collected = grep_collect_tree(payload.clone(), &file, &mode, walk, limits)?.lines;
        Ok(window_grep_lines(
            collected,
            payload.no_matches_body(),
            &mode,
            show,
            offset,
            payload.head_limit,
            grep_context_window(payload),
            &LineShape::for_payload(payload)?,
        ))
    }

    fn assert_single_file_grep_matches(content: &str, label: &str, payload: &GrepPayload) {
        let expected = fs_single_file_grep(content, label, payload);
        let actual = render_single_file_grep(content.as_bytes(), label, payload);
        assert_eq!(actual, expected, "payload: {payload:?}");
    }

    #[test]
    fn render_tree_grep_preserves_context_glob_binary_and_match_window() {
        let files = vec![
            (
                "src/a.rs".to_string(),
                b"alpha\ncontext\nNEEDLE\nafter\nNEEDLE again\n".to_vec(),
            ),
            ("src/skip.txt".to_string(), b"NEEDLE\n".to_vec()),
            ("src/binary.rs".to_string(), b"NEEDLE\0ignored\n".to_vec()),
        ];
        let mut payload = grep_payload("NEEDLE");
        payload.output_mode = Some("content".to_string());
        payload.context_alias = Some(1);
        payload.glob = Some("*.rs".to_string());
        payload.head_limit = Some(3);
        let window = render_tree_grep(&files, &payload).unwrap();
        let output = &window.body;
        assert_eq!(
            output, "src/a.rs\n2-context\n3:NEEDLE\n4-after\n5:NEEDLE again",
            "{output}"
        );
        assert!(!output.contains("skip.txt"), "{output}");
        assert!(!output.contains("binary.rs"), "{output}");
        assert_eq!(window.match_count, Some(2));
        assert_eq!(window.total_units, 2);
        assert_eq!(window.shown, None, "nothing was elided: {output}");
    }

    #[test]
    fn head_limit_counts_matches_not_rendered_lines() {
        let mut source = String::new();
        for index in 0..6 {
            source.push_str(&format!(
                "pad {i}a\npad {i}b\npad {i}c\nNEEDLE {i}\npad {i}d\npad {i}e\npad {i}f\n",
                i = index
            ));
        }
        let files = vec![("src/wide.rs".to_string(), source.into_bytes())];

        let mut payload = grep_payload("NEEDLE");
        payload.output_mode = Some("content".to_string());
        payload.context_alias = Some(3);
        payload.head_limit = Some(3);
        let window = render_tree_grep(&files, &payload).unwrap();
        let body = &window.body;

        for index in 0..3 {
            assert!(body.contains(&format!("NEEDLE {index}")), "{body}");
        }
        for index in 3..6 {
            assert!(!body.contains(&format!("NEEDLE {index}")), "{body}");
        }
        assert!(body.contains("pad 0a"), "before-context: {body}");
        assert!(body.contains("pad 2f"), "after-context: {body}");
        assert!(!body.contains("pad 3"), "next match's group: {body}");

        assert_eq!(window.match_count, Some(6));
        assert_eq!(window.file_count, 1);
        assert_eq!(window.total_units, 6);
        assert_eq!(window.unit_noun, "matches");
        assert_eq!(window.shown, Some(3));
    }

    #[test]
    fn a_capped_grep_is_distinguishable_from_a_complete_one() {
        let files = vec![(
            "src/a.rs".to_string(),
            b"NEEDLE one\nNEEDLE two\nNEEDLE three\n".to_vec(),
        )];
        let mut payload = grep_payload("NEEDLE");
        payload.output_mode = Some("content".to_string());

        let complete = render_tree_grep(&files, &payload).unwrap();
        assert_eq!(complete.shown, None);

        payload.head_limit = Some(3);
        let exact = render_tree_grep(&files, &payload).unwrap();
        assert_eq!(exact.shown, None);
        assert_eq!(exact.body, complete.body);
    }

    #[test]
    fn head_limit_windows_row_modes_by_file() {
        let files = vec![
            ("src/a.rs".to_string(), b"NEEDLE\nNEEDLE\n".to_vec()),
            ("src/b.rs".to_string(), b"NEEDLE\n".to_vec()),
            ("src/c.rs".to_string(), b"NEEDLE\n".to_vec()),
        ];
        let mut payload = grep_payload("NEEDLE");
        payload.output_mode = Some("files_with_matches".to_string());
        payload.head_limit = Some(2);
        let window = render_tree_grep(&files, &payload).unwrap();
        assert_eq!(window.body.lines().count(), 2);
        assert_eq!(window.match_count, None);
        assert_eq!(window.file_count, 3);
        assert_eq!(window.unit_noun, "files");
        assert_eq!(window.shown, Some(2));

        payload.output_mode = Some("count".to_string());
        let window = render_tree_grep(&files, &payload).unwrap();
        assert_eq!(window.body.lines().count(), 2);
        assert_eq!(window.match_count, Some(4));
        assert_eq!(window.file_count, 3);
        assert_eq!(window.shown, Some(2));
    }

    #[test]
    fn render_single_file_grep_matches_filesystem_for_each_option() {
        let mut payload = grep_payload("NEEDLE");
        payload.context_alias = Some(1);
        assert_single_file_grep_matches("alpha\nbeta\nNEEDLE\ngamma\ndelta\n", "ctx.txt", &payload);

        let mut payload = grep_payload("NEEDLE");
        payload.head_limit = Some(1);
        assert_single_file_grep_matches(
            "NEEDLE one\nNEEDLE two\nNEEDLE three\n",
            "f.txt",
            &payload,
        );

        let mut payload = grep_payload("needle");
        payload.case_insensitive = Some(true);
        assert_single_file_grep_matches("NEEDLE\nhay\nNeEdLe\n", "f.txt", &payload);

        let mut payload = grep_payload("NEEDLE");
        payload.output_mode = Some("count".to_string());
        assert_single_file_grep_matches("NEEDLE\nNEEDLE\nhay\n", "f.txt", &payload);
    }

    #[test]
    fn render_single_file_grep_no_matches_reports_no_matches() {
        let payload = grep_payload("absent");
        let rendered = render_single_file_grep(b"alpha\nbeta\n", "f.txt", &payload).unwrap();
        assert_eq!(rendered.shown, None);
        assert_eq!(
            rendered,
            fs_single_file_grep("alpha\nbeta\n", "f.txt", &payload).unwrap()
        );
    }

    #[test]
    fn every_walk_skips_the_store_key_and_other_homes_credentials() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().canonicalize().unwrap();
        let key = root.join("user/.config/cairn/secret-store-prod.ts");
        let relocated = root.join("data/home");
        let credentials = [
            key.clone(),
            relocated.join("clients/laptop.ts"),
            relocated.join("secrets.sealed"),
            root.join("user/.cairn/mcp_auth_secret"),
            root.join("user/.cairn-dev-branch/clients/laptop.ts"),
            root.join("user/.cairn-dev-branch/operator_auth_secret"),
        ];
        let ordinary = root.join("user/.cairn/notes.ts");
        for path in credentials.iter().chain([&ordinary]) {
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, "const needle = 1;\n").unwrap();
        }
        let floor = cairn_sandbox::OperatorCredentialFloor::new(
            Some(root.join("user")),
            [relocated.clone()],
        )
        .with_secret_store_keys([key]);
        let guard = Arc::new(cairn_sandbox::read_guard::ReadGuard::new(floor));
        let walk = HostWalk::begin(guard, Vec::new(), &root).unwrap();

        let payload = grep_payload("needle");
        let limits = GrepWalkLimits::for_payload(&payload);
        let tree = grep_collect_tree(payload, &root, "content", walk.clone(), limits).unwrap();
        let grepped: Vec<_> = tree.lines.iter().map(|line| line.path.as_str()).collect();
        assert_eq!(grepped, ["user/.cairn/notes.ts"]);

        let (globbed, _) =
            glob_matched_paths_walk(root.clone(), "**/*".into(), walk.clone()).unwrap();
        assert_eq!(globbed, [PathBuf::from("user/.cairn/notes.ts")]);

        let ast =
            cairn_core::symbols::search::search(&root, &root, "const needle = $V", None, &walk);
        assert_eq!((ast.files, ast.matches), (1, 1), "{}", ast.body);
        assert!(walk.notice().is_some());
    }

    #[test]
    fn a_glob_selecting_no_files_is_not_reported_as_no_matches() {
        let files = vec![("src/a.rs".to_string(), b"alpha\n".to_vec())];
        let dir = tempfile::tempdir().unwrap();
        std::fs::create_dir(dir.path().join("src")).unwrap();
        std::fs::write(dir.path().join("src/a.rs"), "alpha\n").unwrap();
        let both = |payload: &GrepPayload| -> [GrepWindow; 2] {
            let mode = payload
                .output_mode
                .as_deref()
                .unwrap_or("files_with_matches");
            let tree = grep_collect_tree(
                payload.clone(),
                dir.path(),
                mode,
                floorless_walk(dir.path(), Vec::new()),
                GrepWalkLimits::for_payload(payload),
            )
            .unwrap();
            let shape = LineShape::for_payload(payload).unwrap();
            [
                render_tree_grep(&files, payload).unwrap(),
                finish_tree_grep(tree, payload, mode, &shape),
            ]
        };

        let mut payload = grep_payload("alpha");
        payload.glob = Some("*.py".to_string());
        for window in both(&payload) {
            assert!(
                window.body.starts_with("glob '*.py' matched no files"),
                "{}",
                window.body
            );
            assert!(!window.body.contains(&grep_no_matches_body("alpha", None)));
            assert_eq!((window.file_count, window.total_units), (0, 0));
        }

        payload.glob = Some("**/*.rs output_mode=content".to_string());
        payload.output_mode = Some("content".to_string());
        for window in both(&payload) {
            assert!(
                window
                    .body
                    .starts_with("glob '**/*.rs output_mode=content' matched no files"),
                "{}",
                window.body
            );
            assert!(window.body.contains("whitespace"), "{}", window.body);
            assert_eq!(window.match_count, Some(0));
        }

        let mut payload = grep_payload("absent");
        payload.glob = Some("*.rs".to_string());
        for window in both(&payload) {
            assert_eq!(window.body, grep_no_matches_body("absent", None));
        }
    }
}
