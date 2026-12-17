//! Glob and grep handlers.

use cairn_common::query::QueryParam;
use cairn_core::internal::callback::types::McpCallbackRequest;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::internal::resource_support::values::GrepWindow;
use cairn_symbols::search_util::{
    build_glob_matcher, order_grep_lines, render_grep_lines, render_grep_rows, GrepLine,
};
use grep_searcher::SinkError;
use serde::{Deserialize, Serialize};
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// Grep an in-memory file set (a branch's object tree or an overlay), rendering
/// the same output the filesystem walker renders.
///
/// `Err` is a failure of the search itself — an unusable pattern, mode, glob, or
/// file type. It is never a body: a caller that folded it into one would count
/// the failure text as grep output and head it with a count, presenting an error
/// as a result.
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

/// Select paths before invoking a blob loader, preserving the pre-type glob count.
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

/// Path-only selection shared by metadata push-down and in-memory tree grep.
/// Keep the glob count separate: type exclusions do not mean the glob was empty.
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

/// A tree grep's collected lines, plus how many files its glob selected — the
/// one fact that tells "the pattern hit nothing" from "nothing was searched".
#[derive(Debug, Default)]
struct CollectedTree {
    lines: Vec<GrepLine>,
    /// Files that passed the glob. The in-memory set counts before its file-type
    /// filter; the filesystem walk counts what the walker yields, which is the
    /// same set when a glob is present, because a whitelist override match in
    /// `ignore` short-circuits its type and ignore-file filters.
    files_selected: usize,
}

/// The finalization both tree producers share: window the lines, then, when a
/// glob selected no file at all, say that instead of reporting a pattern that
/// found nothing in files it never searched.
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

/// The body a tree grep renders when its glob selected no files, so the pattern
/// was never searched. Distinct from [`grep_no_matches_body`]: an empty grep
/// over zero files says nothing about the pattern, and reporting it as "no
/// matches" sends a reader to fix a pattern that was never the problem.
///
/// A glob carrying whitespace is most often a query modifier joined with a space
/// instead of `&` (`glob=**/*.rs output_mode=content`), which silently becomes
/// part of the glob; the body names that likely cause.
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

fn should_walk_entry(entry_path: &Path, walk_root: &Path, deny_read: &[PathBuf]) -> bool {
    if entry_path == walk_root {
        return true;
    }

    !cairn_core_base::git::file_targets::path_within_any(entry_path, deny_read)
}

// ---------------------------------------------------------------------------
// Glob / Grep handlers
// ---------------------------------------------------------------------------

const WALK_TIMEOUT: Duration = Duration::from_secs(30);
const GREP_TIMEOUT: Duration = Duration::from_secs(30);

/// Payload for glob tool (matches cairn-cmd GlobInput)
#[derive(Debug, Clone, Deserialize, Serialize)]
pub struct GlobPayload {
    pattern: String,
    path: Option<String>,
}

/// Payload for grep tool (matches cairn-cmd GrepInput)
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
    /// Results skipped before the `head_limit` window, in its unit (matches,
    /// or files under `files_with_matches`/`count`). A read sets it from
    /// `head_offset`, so a capped grep's `continue:` delivers the next results
    /// rather than a wider window over the ones already shown.
    pub offset: Option<u32>,
    pub multiline: Option<bool>,
    /// A line window `(offset, limit)` a single-body grep searches within:
    /// `offset` lines skipped (negative tails), at most `limit` lines. Matches
    /// keep their own line numbers. Set from a read's `offset`/`limit` beside
    /// `grep`; never part of the tool payload.
    #[serde(skip)]
    pub line_window: Option<(i64, Option<usize>)>,
    /// ripgrep's `-o`: render only the matched text of each match, one row per
    /// match under its line number, and no context rows.
    #[serde(default)]
    pub only_matching: Option<bool>,
    /// The target's `offset`/`limit` page something other than lines (its own
    /// records, a transcript's fields), so a windowed line cannot be re-read
    /// whole by its number. Only changes what the windowing note advises.
    #[serde(skip)]
    pub lines_unaddressable: bool,
    /// Render every kept line whole. A grep composed into a model's context
    /// windows a line past [`LONG_LINE_CAP`] around its matches so one minified
    /// line cannot spend the read's budget; a grep from code returns each line
    /// as it is. Set from the read's audience; never part of the tool payload.
    #[serde(skip)]
    pub whole_lines: bool,
    #[serde(default)]
    pub exclude: Option<String>,
}

impl GrepPayload {
    pub fn no_matches_body(&self) -> String {
        grep_no_matches_body(&self.pattern, self.exclude.as_deref())
    }

    /// This grep shaped for the audience `request` reads for: whole lines for
    /// code, windowed long lines for a model's context.
    pub fn for_reader(mut self, request: &McpCallbackRequest) -> Self {
        self.whole_lines = !request.is_model_facing();
        self
    }
}

/// Resolve the search directory from the payload path and the agent cwd.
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

/// Default grep output mode for a target that has already been classified as
/// one file or a tree. Grepping a single file should print matching lines (you
/// already named the file — echoing it back is useless and dead-ends agents
/// into shelling out to grep), while grepping a tree lists which files matched.
///
/// The classification is the caller's: a filesystem walk stats the path, and a
/// logical project read classifies against the branch's object tree. Taking the
/// decision rather than a path keeps a target that has no host path — every
/// logical `file:` read — from being misclassified as a tree by a `stat` that
/// was never going to find it.
fn default_grep_output_mode(single_file: bool) -> &'static str {
    if single_file {
        "content"
    } else {
        "files_with_matches"
    }
}

/// Resolve the effective grep output mode. An explicit `output_mode` always
/// wins. Absent one, context flags (`-C`/`-A`/`-B`/`context`) force `content`:
/// asking for context lines around a bare filename is meaningless, so a
/// directory grep with `-C=N` would otherwise silently drop both the context
/// and the matched lines. With no override and no context request, fall back to
/// the target-aware default (see `default_grep_output_mode`).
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

/// Matched files for a glob, as paths relative to the resolved search dir,
/// sorted most-recently-modified first.
pub(crate) struct GlobMatches {
    pub search_dir: PathBuf,
    pub pattern: String,
    pub paths: Vec<PathBuf>,
    pub timed_out: bool,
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

    let deny_read = orch.sandbox_deny_read();

    let pattern = payload.pattern.clone();
    let search_dir_for_walk = search_dir.clone();
    let result = tokio::time::timeout(
        WALK_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            glob_matched_paths_walk(search_dir_for_walk, pattern, deny_read)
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
    })
}

pub(crate) fn glob_matched_paths_walk(
    search_dir: PathBuf,
    pattern: String,
    deny_read: Vec<PathBuf>,
) -> Result<(Vec<PathBuf>, bool), String> {
    let matcher = build_glob_matcher(&pattern)?;
    let filter_root = search_dir.clone();
    let walker = ignore::WalkBuilder::new(&search_dir)
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .filter_entry(move |entry| should_walk_entry(entry.path(), &filter_root, &deny_read))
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

/// Append the shared "search timed out" warning to a glob result body.
pub(crate) fn glob_timeout_warning() -> String {
    format!(
        "\n\n[WARNING: Search timed out after {}s — results are incomplete. \
         Try a more specific path or pattern to narrow the search.]",
        WALK_TIMEOUT.as_secs()
    )
}

/// The body every glob entry point renders when a pattern matched nothing.
///
/// Shared so the live filesystem walk and the branch/overlay projection spell an
/// absence identically — one message with one meaning, rather than two spellings
/// neither of which a reader downstream can recognize.
pub(crate) fn glob_no_matches_body(pattern: &str, location: impl std::fmt::Display) -> String {
    format!("No files matched pattern '{pattern}' in {location}")
}

/// Grep a filesystem tree — in-process ripgrep over the host filesystem —
/// resolving `payload.path` against `cwd`.
///
/// `Err` is a failed search (unusable payload/pattern/mode, a timeout, a worker
/// failure), never a body — see [`render_tree_grep`].
pub(crate) async fn handle_grep(
    orch: &Orchestrator,
    cwd: &str,
    payload: GrepPayload,
) -> Result<GrepWindow, String> {
    let search_path = resolve_search_dir(cwd, payload.path.as_deref());
    log::info!(
        "grep called: pattern={}, path={}",
        payload.pattern,
        search_path.display()
    );

    // Validate output mode early. An explicit `output_mode` always wins;
    // otherwise the default is target-aware (see `default_grep_output_mode`),
    // except that context flags (`-C`/`-A`/`-B`/`context`) force `content`.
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
    let deny_read = orch.sandbox_deny_read();

    let walk_mode = output_mode.clone();
    let walk_payload = payload.clone();
    // Collect structurally and window before rendering: the cap counts matches,
    // and only `GrepLine::is_match` can tell a match from its context once line
    // numbers are off.
    let result = tokio::time::timeout(
        GREP_TIMEOUT,
        tokio::task::spawn_blocking(move || {
            let limits = GrepWalkLimits::for_payload(&walk_payload);
            grep_collect_tree(walk_payload, &search_path, &walk_mode, deny_read, limits)
        }),
    )
    .await;

    match result {
        Ok(Ok(Ok(tree))) => Ok(finish_tree_grep(tree, &payload, &output_mode, &shape)),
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

/// A content source for a single-file grep: a filesystem path (live directory
/// walk), an in-memory byte slice (single-file read / archival reconstruction),
/// or a stream too large to materialize (a log window).
enum GrepSource<'a> {
    Path(&'a Path, SearchControl),
    Bytes(&'a [u8]),
    Reader(Box<dyn Read + 'a>),
}

/// Run a configured searcher over one source. Files use a deadline-aware reader
/// rather than `search_path`, so an outer timeout can cooperatively stop a scan
/// that is already inside one large file instead of detaching hidden work.
fn run_search<S: grep_searcher::Sink>(
    searcher: &mut grep_searcher::Searcher,
    matcher: &GrepMatcher,
    source: GrepSource<'_>,
    sink: S,
) -> Result<(), S::Error> {
    match source {
        GrepSource::Path(path, control) => {
            let file = std::fs::File::open(path).map_err(S::Error::error_io)?;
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

// WHY: grep-searcher's default `find_candidate_line` reports a candidate, not a
// confirmed line, so the searcher re-checks it through `find_at`, which excludes.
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

/// ripgrep's `-m N` for one file. The cap is not "stop at the Nth match":
/// ripgrep keeps printing that match's after-context window, and a line inside
/// the window that itself matches renders as a *match* (`:` separator) while
/// neither counting toward the cap nor extending the window. Carrying the
/// after-context alongside the count is what lets the sink reproduce that.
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

/// The context window a payload asks for: the `-C`/`context` alias supplies
/// both sides, and `-A`/`-B` override their own side. The single resolution
/// used by the searcher, the warm index params, and the renderer's group
/// separators.
pub(crate) fn grep_context_window(payload: &GrepPayload) -> (usize, usize) {
    let combined = payload.context_alias.or(payload.context);
    (
        payload.before_context.or(combined).unwrap_or(0) as usize,
        payload.after_context.or(combined).unwrap_or(0) as usize,
    )
}

/// Build the searcher (binary detection, line numbers, context window) for a
/// grep. Shared by the directory walker and the single-file bytes renderer.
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

/// Collect one source's grep hits as [`GrepLine`]s, appending to `lines`. This
/// is the single per-file collector shared by the directory walker
/// (`grep_search`), the tree renderer, and the single-file bytes renderer, and
/// it produces the same model the warm index produces — so
/// [`render_grep_lines`] is the only place output bytes are decided.
///
/// `files_with_matches` and `count` need only match coordinates, so their lines
/// carry no text; the renderer projects them to paths and per-path counts.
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
    // `-m 0` asks for no matches at all — ripgrep prints nothing and exits 1.
    // Short-circuit before searching so no output mode can record a first hit
    // and only then discover the cap.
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
                /// Last line the capped match's after-context window reaches,
                /// set once the cap is hit. See [`GrepCap`].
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
                    // Inside the capped match's window this line still renders
                    // as a match, but it neither counts toward the cap nor
                    // extends the window.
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
                    // With no after-context there is nothing left to drain.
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

/// The body every grep entry point renders when a search produced nothing.
///
/// Exported so the header-count projection can recognize an empty result in any
/// output mode: a `files_with_matches` body is otherwise one line per matched
/// file, and this message would count as a file.
pub fn grep_no_matches_body(pattern: &str, exclude: Option<&str>) -> String {
    match exclude {
        Some(exclude) => {
            format!("No matches found for pattern '{pattern}' (excluding '{exclude}')")
        }
        None => format!("No matches found for pattern '{pattern}'"),
    }
}

/// The unit a `head_limit` window counts in each output mode: a `content` body
/// is match lines plus their context, while a `files_with_matches` or `count`
/// body is exactly one row per file.
fn grep_window_unit(output_mode: &str) -> &'static str {
    match output_mode {
        "content" => "matches",
        _ => "files",
    }
}

/// Window collected grep lines and render them: the empty-result message, the
/// counts of the WHOLE result, and the `offset`/`head_limit` window — the one
/// finalization every grep entry point shares.
///
/// The window counts MATCHES, not rendered lines. Under `-C=3` one match costs
/// four or more lines plus a separator, so a line-based cap stopped an
/// enumeration at roughly an eighth of the limit the caller asked for while the
/// header reported the fragment as the total. Under
/// `files_with_matches`/`count`, whose bodies carry one row per file, the unit
/// is the file.
///
/// Selection happens on the structured lines, before rendering, because the
/// rendered text cannot be classified: with `-n=false` a content row is bare
/// text with no `path:N:` prefix, so nothing in the bytes distinguishes a match
/// from its context. `is_match` is the ground truth and is always available
/// here.
///
/// After selection, each kept `content` line is shaped by `shape` (see
/// [`shape_grep_lines`]): long lines are windowed around their matches, or
/// reduced to the matched text under `only_matching`. Shaping happens after
/// the counts and the window, so it changes what a match looks like and never
/// what counts as one.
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

    // Select over the order and deduplication the reader will see.
    order_grep_lines(&mut lines);

    // Counted over the whole result, before any window: this is the answer to
    // "how many are there", which is the entire value of an enumeration.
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
    // A `files_with_matches` body carries no match dimension at all; its honest
    // count is the file count.
    let match_count = (output_mode != "files_with_matches").then_some(match_count);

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
        // Anything elided — by the cap or by an offset that skipped past
        // results — makes this body a sample rather than the set.
        shown: (shown < total_units).then_some(shown),
        unit_noun,
        total_units,
        unit_ends,
    }
}

/// A line longer than this many characters renders as windows around its
/// matches instead of whole. Formatted source stays far below it (rustfmt and
/// prettier wrap at 80-120 columns, so even a long string literal rarely nears
/// 400), which keeps an ordinary code grep byte-identical; minified JSON, a
/// one-line HTML or markdown table row, or a log line carrying a payload runs
/// to tens of thousands. At 400 a read can carry many matching rows within its
/// client's delivery limit, where one uncapped line could consume all of it.
const LONG_LINE_CAP: usize = 400;
/// Characters kept on each side of an occurrence in a windowed line: enough for
/// a JSON key and its value or the sentence around a word, and two of them plus
/// the match fit within [`LONG_LINE_CAP`].
const MATCH_WINDOW_RADIUS: usize = 150;
/// Windows rendered per long line. A line can hold thousands of occurrences
/// (every version object of a crate's JSON); four bounds one windowed row to
/// about 1.6k characters, and the marker reports how many occurrences the row
/// left out. `only_matching` is the tool for listing every one.
const MAX_WINDOWS_PER_LINE: usize = 4;

/// How [`window_grep_lines`] shapes a kept line before it renders.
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

/// Byte spans of every occurrence of the grep's pattern in one line, found by
/// the same matcher the search used.
fn match_spans(matcher: &grep_regex::RegexMatcher, text: &str) -> Vec<(usize, usize)> {
    use grep_matcher::Matcher;
    let mut spans = Vec::new();
    // The regex matcher's error type is uninhabited; the search cannot fail.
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

/// The head of an over-long text (a context line, or a match with nothing to
/// centre on), followed by its marker.
fn head_window(text: &str, marker: String) -> String {
    let end = floor_boundary(text, 2 * MATCH_WINDOW_RADIUS);
    format!("{}… [{marker}]", &text[..end])
}

/// Render a long matched line as windows of [`MATCH_WINDOW_RADIUS`] around
/// each occurrence in `spans`. Windows that touch merge while the merged window
/// stays within [`LONG_LINE_CAP`]; past that a new window starts where the last
/// ended, so dense occurrences cannot grow one window into the whole line. `…`
/// marks each elided stretch, and the marker gives the line's full length and,
/// when [`MAX_WINDOWS_PER_LINE`] cut the row short, how many occurrences it
/// shows.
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

/// Shape the kept `content` lines of a grep, returning them with the number of
/// rows that were windowed.
///
/// - A line (match or context) over [`LONG_LINE_CAP`] characters is windowed
///   around its occurrences, or cut to its head when it has none to centre
///   on. Shorter lines are untouched, so a grep over ordinary source renders
///   exactly as before. Under `whole_lines` nothing is windowed.
/// - Under `only_matching` context rows are dropped and each match line
///   becomes its matched substrings, one row each. Rows sharing a line number
///   would collapse in [`render_grep_lines`]'s coordinate dedupe, so the
///   fragments ride in one line's text joined by the row prefix the renderer
///   gives that line (`N:`, or nothing under `-n=false`). That prefix is exact
///   because this finalizer always renders in heading style, where a row
///   never carries its path.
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
        // Bytes bound characters from above: most lines skip the count.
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

/// The closing line of a body whose rows were windowed: says so, and names how
/// to see a whole line where the target can address one by number.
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

/// Keep the lines inside the `[offset, offset + head_limit)` window, counted in
/// whole units.
///
/// In `content` mode a unit is one match together with the context lines that
/// render with it, so the result reads as if only the selected matches had
/// matched. A line that falls inside a selected match's context window is kept
/// whatever it is: dropping a matched line from the middle of a context run
/// would leave a hole the reader cannot see, and rendering it as context would
/// misdescribe it. This mirrors ripgrep's own `-m N`, where a match inside the
/// capped match's window still prints as a match (see [`GrepCap`]).
///
/// In the row modes a unit is a file, so the window keeps whole files.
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

    // The selected matches, and the line span each one's context covers.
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
                // Ascending by construction: any selected match whose context
                // window covers this line keeps it.
                let low = line.line_number.saturating_sub(after as u64);
                let high = line.line_number.saturating_add(before as u64);
                let start = matched.partition_point(|number| *number < low);
                matched.get(start).is_some_and(|number| *number <= high)
            })
        })
        .cloned()
        .collect()
}

/// Render a grep over a single file's bytes, reproducing the live single-file
/// read-grep output without touching the filesystem. The live read feeds this
/// from disk; archival reconstruction will feed it from a git blob. A single
/// file always defaults to `content` mode (you already named the file), and
/// directory/glob/file-type walks stay in `grep_search`. Both paths share this
/// module's matcher, searcher, per-file collection, and finalization helpers, so
/// there is no frozen second copy of the grep-rendering logic.
///
/// `Err` is a failed search, never a body — see [`render_tree_grep`].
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

/// The lines a grep over one file's bytes collects, before any window or
/// rendering, after validating its output mode. Shared by
/// [`render_single_file_grep`] and the frozen archived-read decoder
/// (`read::summer2026`), so both search exactly alike and differ only in how
/// they lay the lines out.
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
    // `files_with_matches` stops at a file's first match, which may lie
    // outside the window while a later one lies inside it; under a window,
    // every match is collected and the window decides.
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

// ---------------------------------------------------------------------------
// Shared grep param/payload helpers used by both the file-tree pushdown path
// and the universal post-render grep over already-materialized bodies.
// ---------------------------------------------------------------------------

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

/// Build a [`GrepPayload`] from the shared grep modifier params (`context`,
/// `-A`/`-B`/`-C`, `-i`, `-n`, `head_limit`, `head_offset`, `multiline`). The caller supplies
/// the target-specific fields (`pattern`, `glob`, `file_type`, `output_mode`,
/// `offset`) and an optional `head_limit_fallback` (the `limit` alias). This is
/// the single field-mapping shared by the filesystem projection parser and the
/// universal body-grep parser so neither carries a frozen second copy.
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

/// Parse the universal body-grep payload from a target's query params. Returns
/// `None` when no `grep` is present (the caller renders the body normally).
///
/// A materialized body has no file dimension, so `type` (file-type walk) and
/// `glob` (unless the caller `allow_glob`, only `/changed`, which keeps `glob`
/// as its own pushdown applied before grep) are refused. `output_mode=count`
/// counts the body's matches, and `files_with_matches` is that count too.
/// `offset` chooses a line window grep searches within, sized by `limit`;
/// without `offset`, `limit` aliases `head_limit`.
pub(crate) fn body_grep_payload(
    params: &[QueryParam],
    allow_glob: bool,
) -> Result<Option<GrepPayload>, String> {
    body_grep_payload_with(params, allow_glob, false)
}

/// [`body_grep_payload`] for a body whose renderer may own `offset`/`limit`.
/// When `renderer_pages`, both keys belong to the resource (they choose the
/// page grep runs over), so `offset` composes with grep and `limit` is not
/// read as `head_limit`.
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

/// Run the universal post-render grep over an already-materialized body (a
/// rendered resource, web markdown, artifact, or transcript): grep the produced
/// text through the same matcher, searcher, and window the single-file path
/// uses, with path-less output. The window's counts are the body's own.
pub fn grep_materialized_body(body: &str, payload: &GrepPayload) -> Result<GrepWindow, String> {
    let collected = collect_grep_bytes(
        body.as_bytes(),
        "",
        payload,
        grep_searcher::BinaryDetection::none(),
    )?;
    window_single_file_grep(collected, payload)
}

/// [`grep_materialized_body`] over text streamed from `reader`, for a body too
/// large to build (a log window). The same matcher, searcher and window decide
/// the result, so the two agree on any text both can hold; line numbers count
/// the lines `reader` yields. A line window needs the body's length up front,
/// so it is refused here.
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

/// Engine-level bounds for one filesystem grep walk that the agent-facing
/// [`GrepPayload`] cannot express: the ripgrep-style glob list (repeated
/// `--glob`, `!` negations, the synthetic filename glob an explicit file target
/// produces), rg's `-m N` per-file match cap, and the deadline plus shared
/// cancel flag an outer timeout uses to stop a walk that is already inside one
/// large file.
#[derive(Clone)]
pub(crate) struct GrepWalkLimits {
    pub globs: Vec<String>,
    pub max_per_file: Option<usize>,
    pub timeout: Duration,
    pub cancelled: Arc<AtomicBool>,
}

impl GrepWalkLimits {
    /// The `read ?grep=` walk: the payload's single glob, no per-file cap, the
    /// module timeout, and no external cancellation.
    fn for_payload(payload: &GrepPayload) -> Self {
        Self {
            globs: payload.glob.clone().into_iter().collect(),
            max_per_file: None,
            timeout: GREP_TIMEOUT,
            cancelled: Arc::new(AtomicBool::new(false)),
        }
    }
}

/// Perform the actual in-process grep search over a filesystem tree.
pub fn grep_search(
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

/// The glob override set a search applies to candidate paths. Both content
/// sources build it here so `--glob` means exactly the same thing whether the
/// bytes came off the filesystem or out of the object store. `root` is what
/// candidate paths are matched relative to: the walk root for a filesystem
/// walk, the empty path for store entries, which are already repo-relative.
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

/// The `-t`/`--type` filter, shared by both content sources for the same reason
/// [`build_walk_overrides`] is.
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

/// [`grep_search`] under explicit walk bounds, rendered in the read surface's
/// heading form.
fn grep_search_with_limits(
    payload: GrepPayload,
    search_path: &Path,
    output_mode: &str,
    show_line_numbers: bool,
    deny_read: Vec<PathBuf>,
    limits: GrepWalkLimits,
) -> Result<String, String> {
    let (before, after) = grep_context_window(&payload);
    let tree = grep_collect_tree(payload, search_path, output_mode, deny_read, limits)?;
    Ok(render_grep_lines(
        tree.lines,
        output_mode,
        show_line_numbers,
        false,
        before > 0 || after > 0,
    ))
}

/// Walk a filesystem tree and collect its grep hits as structured lines.
///
/// Collection and rendering are separate so a caller can window the lines
/// before they become bytes — a `head_limit` that caps matches has to select on
/// `is_match`, which only exists here.
fn grep_collect_tree(
    payload: GrepPayload,
    search_path: &Path,
    output_mode: &str,
    deny_read: Vec<PathBuf>,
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
    let filter_root = search_path.to_path_buf();
    walker_builder
        .hidden(false)
        .git_ignore(true)
        .git_global(true)
        .git_exclude(true)
        .filter_entry(move |entry| should_walk_entry(entry.path(), &filter_root, &deny_read));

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

        // Virtual search reads regular files only. Special entries such as
        // FIFOs can block in `File::open` before cooperative cancellation is
        // observable, while symlink/device semantics belong to native CLI
        // execution rather than the node-tree read contract.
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
            GrepSource::Path(&path, control),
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
        // An empty pattern and the file-walk selectors are refused on a single
        // materialized body.
        assert!(body_grep_payload(&[qp("grep", "")], false).is_err());
        assert!(body_grep_payload(&[qp("grep", "x"), qp("type", "rust")], false).is_err());
        // glob is rejected unless the caller (only `/changed`) allows it.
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
        // `offset` composes with grep, and `limit` sizes the page rather than
        // capping matches.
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
        // An explicit head_limit wins over the limit alias.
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
        // A complete result confesses nothing, because nothing was elided.
        assert_eq!(window.shown, None);
        // Path-less, line-number-prefixed match lines.
        assert!(rendered.contains("2:needle one"), "{rendered}");
        assert!(rendered.contains("4:needle two"), "{rendered}");
        assert!(!rendered.contains(":2:"), "no path prefix: {rendered}");

        // An empty result yields the shared finalizer's message.
        let payload = body_grep_payload(&[qp("grep", "zzz")], false)
            .unwrap()
            .unwrap();
        let window = grep_materialized_body(body, &payload).unwrap();
        assert_eq!(window.match_count, Some(0));

        // An unusable pattern is a failed search, not a body: it must never
        // reach a caller as text that a header would then count.
        let mut invalid = payload.clone();
        invalid.pattern = "(unclosed".to_string();
        grep_materialized_body(body, &invalid).unwrap_err();

        // A one-line JSON document (a crates.io response) renders as windows
        // around its occurrences rather than whole, and still counts as the one
        // matched line it is.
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
        // A long context line is cut to its head with the same marker.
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
        // A grep from code returns the long lines whole, with no note.
        let mut whole = payload.clone();
        whole.whole_lines = true;
        assert_eq!(
            grep_materialized_body(&body, &whole).unwrap().body,
            format!("1:preamble\n2-{json}")
        );

        // `only_matching` prints each matched text on its own numbered row.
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
        // The flag is bare, or one of true|false|1|0; anything else is refused
        // naming those forms.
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

        // Where `offset` pages records, the note does not promise a line read.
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
        // End-to-end: resolving the mode for a directory + context flag yields
        // `content`, and grepping the directory in that mode surfaces the match
        // plus its surrounding context lines.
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

    /// Reference single-file grep through the filesystem walker — the behavior
    /// `render_single_file_grep` must reproduce byte-for-byte from in-memory
    /// bytes. Both paths share this module's matcher/searcher/collect/finalize
    /// helpers, so this asserts the two entry points stay in lockstep.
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
        let collected = grep_collect_tree(payload.clone(), &file, &mode, Vec::new(), limits)?.lines;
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

    /// `head_limit = 3` over a fixture with two matches: the cap counts
    /// MATCHES, so both matches and all their context render and nothing is
    /// reported as elided. Under the old line-based cap the same read kept three
    /// rendered lines and dropped the second match entirely.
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

    /// The reported defect. With `-C=3` one match costs at least four rendered
    /// lines, so a line-counting cap stopped an enumeration far short of the
    /// limit the caller asked for — and reported the fragment's size as the
    /// answer, which is how a planner concluded there were four call sites when
    /// there were six.
    ///
    /// Break either half and this fails: slice by line and the third match
    /// vanishes; count the printed body and `match_count` drops to 3.
    #[test]
    fn head_limit_counts_matches_not_rendered_lines() {
        // Six matches, each carrying six context lines under -C=3.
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

        // Exactly three matches, each with its context — not three lines.
        for index in 0..3 {
            assert!(body.contains(&format!("NEEDLE {index}")), "{body}");
        }
        for index in 3..6 {
            assert!(!body.contains(&format!("NEEDLE {index}")), "{body}");
        }
        assert!(body.contains("pad 0a"), "before-context: {body}");
        assert!(body.contains("pad 2f"), "after-context: {body}");
        assert!(!body.contains("pad 3"), "next match's group: {body}");

        // The counts answer "how many are there", and the window says plainly
        // how much of that the body carries.
        assert_eq!(window.match_count, Some(6));
        assert_eq!(window.file_count, 1);
        assert_eq!(window.total_units, 6);
        assert_eq!(window.unit_noun, "matches");
        assert_eq!(window.shown, Some(3));
    }

    /// A complete read and a capped one must not look alike. The only difference
    /// between these two calls is the cap, and it has to be visible.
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

        // A cap at or above the total elides nothing and says so.
        payload.head_limit = Some(3);
        let exact = render_tree_grep(&files, &payload).unwrap();
        assert_eq!(exact.shown, None);
        assert_eq!(exact.body, complete.body);
    }

    /// In `files_with_matches` and `count` a rendered row IS one file, so the
    /// window's unit is the file and the totals still describe the whole result.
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
        // Four matches across three files exist, whatever two rows we printed.
        assert_eq!(window.match_count, Some(4));
        assert_eq!(window.file_count, 3);
        assert_eq!(window.shown, Some(2));
    }

    /// Context, head_limit, case-insensitivity and count mode each reach the
    /// in-memory path exactly as they reach the filesystem walker.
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
        // An absence is complete: there is nothing elided to confess.
        assert_eq!(rendered.shown, None);
        assert_eq!(
            rendered,
            fs_single_file_grep("alpha\nbeta\n", "f.txt", &payload).unwrap()
        );
    }

    /// A glob that selects no file never runs the pattern, and both tree
    /// producers — the in-memory set and the filesystem walk — say so instead of
    /// reporting "no matches". A glob that selects files the pattern misses still
    /// reports no matches, so the two absences stay distinguishable.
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
                Vec::new(),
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

        // A modifier joined with a space instead of `&` lands inside the glob.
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
