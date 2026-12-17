//! A branch's changes to Rust that compiles only on one operating system, and
//! the lanes that give that code its first verdict.
//!
//! Branch lanes judge on Linux, so a change inside `#[cfg(target_os =
//! "macos")]` or a Windows-gated module is compiled by none of them. The
//! handoff notice and an agent's merge reply say so, naming the files, the
//! main-cadence lanes that will judge them after the merge, and the check
//! request that would judge them on the branch head now. Nothing is held or
//! refused on it.
//!
//! The detector is `cairn-cfg-gates`, the same walk main's `macos-tests` lane
//! selects its tests with. It sees textual cfg gates on changed lines and gated
//! modules; a platform-dependent type used from ungated code, `cfg_attr`, and
//! gates inside macros or function bodies go unseen, so the absence of a line
//! is never a claim that a change is platform-neutral.
//!
//! Coverage is decided per file, because a lane's impact gate is a trigger, not
//! a promise to compile or run everything a diff touched: each file's lanes are
//! the ones whose gate applies to that file alone, and a lane runs a file's
//! tests only when its command selects that crate's tests. A gap is answered
//! only when every one of its files has a verdict from one of its own lanes.

use crate::config::project_settings::{CheckCommand, CheckWhen};
use cairn_cfg_gates::{gated_spans, GatedSpan, ReadSource};
use std::collections::{HashMap, HashSet};

/// The operating systems whose gated code is looked for, in the order their
/// gaps are reported.
pub(crate) const GATED_OSES: [&str; 2] = ["macos", "windows"];

/// How many files a notice line names before "and N more".
const NAMED_FILES: usize = 3;

/// Changed code that compiles only on `os`, and who answers for it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformGap {
    pub os: String,
    pub files: Vec<GapFile>,
    /// Every file has a verdict on the head from one of its answering lanes.
    #[serde(default)]
    pub answered: bool,
}

/// One changed file inside a gated span, and the lanes that answer it.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GapFile {
    pub file: String,
    /// The gated span's module path.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub module: String,
    /// The kind of target the file was reached from (`lib`, `bin`, `test`,
    /// `other`). A module file a lib and a bin both declare is two entries:
    /// a lane that builds one target answers only that copy.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub target: String,
    /// A gated span the change touched in this file holds a test.
    #[serde(default)]
    pub tests: bool,
    /// The main-cadence lanes whose verdict platforms include the OS and
    /// whose impact gate applies to this file. Empty when no lane on any
    /// cadence compiles it.
    #[serde(default)]
    pub lanes: Vec<String>,
    /// The lanes among `lanes` that run this file's tests.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub runners: Vec<String>,
    /// The lanes to request on the branch head to judge this file now.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recommended: Vec<String>,
    /// The lane whose verdict on the head answered this file.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
}

impl GapFile {
    /// The lanes whose verdict answers this file: the ones that run its tests
    /// when it has tests some lane runs, otherwise every lane that compiles it.
    pub(crate) fn answering(&self) -> &[String] {
        if self.tests && !self.runners.is_empty() {
            &self.runners
        } else {
            &self.lanes
        }
    }
}

fn union(files: &[GapFile], of: impl Fn(&GapFile) -> &[String]) -> Vec<String> {
    let mut lanes: Vec<String> = files.iter().flat_map(|file| of(file).to_vec()).collect();
    lanes.sort();
    lanes.dedup();
    lanes
}

impl PlatformGap {
    /// Mark each file answered by the first of its answering lanes that
    /// `has_verdict` on the head, and the gap answered when all are.
    pub(crate) fn answer(&mut self, has_verdict: &dyn Fn(&str) -> bool) {
        for file in &mut self.files {
            file.answered_by = file
                .answering()
                .iter()
                .find(|lane| has_verdict(lane))
                .cloned();
        }
        self.answered = self.files.iter().all(|file| file.answered_by.is_some());
    }

    /// The gap's unanswered files, or `None` when every file is answered.
    pub(crate) fn unanswered(&self) -> Option<PlatformGap> {
        let files: Vec<GapFile> = self
            .files
            .iter()
            .filter(|file| file.answered_by.is_none())
            .cloned()
            .collect();
        (!files.is_empty()).then(|| PlatformGap {
            os: self.os.clone(),
            files,
            answered: false,
        })
    }

    /// The lanes that answered any of its files.
    pub(crate) fn answered_by(&self) -> Vec<String> {
        let mut lanes: Vec<String> = self
            .files
            .iter()
            .filter_map(|file| file.answered_by.clone())
            .collect();
        lanes.sort();
        lanes.dedup();
        lanes
    }
}

pub(crate) fn os_label(os: &str) -> &str {
    match os {
        "macos" => "macOS",
        "windows" => "Windows",
        other => other,
    }
}

/// A changed file and the lines it changed at the head.
pub(crate) type ChangedLines = (String, Vec<(u32, u32)>);

fn parent(path: &str) -> &str {
    path.rsplit_once('/').map_or("", |(dir, _)| dir)
}

fn under(dir: &str, rest: &str) -> String {
    if dir.is_empty() {
        rest.to_string()
    } else {
        format!("{dir}/{rest}")
    }
}

/// The directory of the nearest crate holding `file` (`""` for the root).
fn crate_dir<'a>(file: &'a str, exists: &dyn Fn(&str) -> bool) -> Option<&'a str> {
    let mut dir = parent(file);
    loop {
        if exists(&under(dir, "Cargo.toml")) {
            return Some(dir);
        }
        if dir.is_empty() {
            return None;
        }
        dir = parent(dir);
    }
}

fn relative<'a>(file: &'a str, dir: &str) -> &'a str {
    if dir.is_empty() {
        file
    } else {
        file.strip_prefix(dir)
            .and_then(|rest| rest.strip_prefix('/'))
            .unwrap_or(file)
    }
}

/// The directories under a crate whose `.rs` files are each a crate root.
const ROOT_DIRS: [&str; 4] = ["tests", "examples", "benches", "src/bin"];

/// The crate roots whose module trees can hold `files`: each file's nearest
/// crate's `src/lib.rs`, `src/main.rs` and `build.rs`, and, for a file under
/// one of [`ROOT_DIRS`], every root in that directory (`list` names a
/// directory's `.rs` files), since an integration test's modules live beside
/// it.
pub(crate) fn crate_roots(
    files: &[&str],
    exists: &dyn Fn(&str) -> bool,
    list: &dyn Fn(&str) -> Vec<String>,
) -> Vec<(String, RootKind)> {
    let mut roots: Vec<(String, RootKind)> = Vec::new();
    let mut push = |root: String, dir: &str| {
        if !roots.iter().any(|(known, _)| *known == root) {
            let kind = RootKind::of(relative(&root, dir));
            roots.push((root, kind));
        }
    };
    for file in files {
        let Some(dir) = crate_dir(file, exists) else {
            continue;
        };
        for root in ["src/lib.rs", "src/main.rs", "build.rs"] {
            let root = under(dir, root);
            if exists(&root) {
                push(root, dir);
            }
        }
        let rel = relative(file, dir);
        for root_dir in ROOT_DIRS {
            if rel.starts_with(&format!("{root_dir}/")) {
                for root in list(&under(dir, root_dir)) {
                    push(root, dir);
                }
            }
        }
    }
    roots
}

/// The kind of target a crate root builds, which decides whether a test
/// lane's selection compiles it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RootKind {
    /// `src/lib.rs`: the lib target, the only one `--lib` and `--os-gated`
    /// build tests for.
    Lib,
    /// `src/main.rs` or `src/bin/*.rs`.
    Bin,
    /// `tests/*.rs`: an integration test binary.
    Test,
    /// An example, bench or build script: no test lane runs it.
    Other,
}

impl RootKind {
    fn label(self) -> &'static str {
        match self {
            Self::Lib => "lib",
            Self::Bin => "bin",
            Self::Test => "test",
            Self::Other => "other",
        }
    }

    fn of(rel: &str) -> Self {
        match rel {
            "src/lib.rs" => Self::Lib,
            "src/main.rs" => Self::Bin,
            _ if rel.starts_with("src/bin/") => Self::Bin,
            _ if rel.starts_with("tests/") => Self::Test,
            _ => Self::Other,
        }
    }
}

/// The `[package] name` of the crate whose manifest is `manifest`.
fn package_name(manifest: &str) -> Option<String> {
    let mut in_package = false;
    for line in manifest.lines() {
        let line = line.trim();
        if line.starts_with('[') {
            in_package = line == "[package]";
            continue;
        }
        if !in_package {
            continue;
        }
        if let Some(value) = line
            .strip_prefix("name")
            .map(str::trim_start)
            .and_then(|rest| rest.strip_prefix('='))
        {
            return Some(value.trim().trim_matches('"').to_string());
        }
    }
    None
}

/// One changed file inside one gated span, reached from a root of `root`'s
/// kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct GatedHit {
    pub(crate) os: String,
    pub(crate) file: String,
    pub(crate) module: String,
    pub(crate) tests: bool,
    pub(crate) root: RootKind,
    /// The test name, or the prefix every test inside a gated module has,
    /// that a name filter is matched against.
    pub(crate) test_path: String,
}

/// The changed lines that fall inside a gated span of a `root` walk. A file
/// wholly inside a gated module is a hit however it changed.
pub(crate) fn gated_hits(
    changed: &[ChangedLines],
    spans: &[GatedSpan],
    root: RootKind,
) -> Vec<GatedHit> {
    let mut hits = Vec::new();
    for (file, ranges) in changed {
        for span in spans {
            let whole = span.files.iter().any(|whole| whole == file);
            let touched = span.file == *file
                && ranges
                    .iter()
                    .any(|(start, end)| *start <= span.end_line && *end >= span.start_line);
            if whole || touched {
                hits.push(GatedHit {
                    os: span.os.clone(),
                    file: file.clone(),
                    module: span.path.clone(),
                    tests: span.contains_tests,
                    root,
                    test_path: match span.kind {
                        cairn_cfg_gates::SpanKind::Module => format!("{}::", span.path),
                        _ => span.path.clone(),
                    },
                });
            }
        }
    }
    hits
}

fn runs_any_tests(check: &CheckCommand) -> bool {
    check.command.contains("--os-gated") || check.command.contains("test:rust")
}

/// What a test lane builds and runs of crate `krate`, read from its command.
#[derive(Debug, Clone, PartialEq, Eq)]
struct TestSelection {
    /// Only the lib target's tests: `--lib`, or `--os-gated`, whose filterset
    /// the runner builds by walking the lib root alone.
    lib_only: bool,
    /// Name filters after `--`, each matched as a substring of a test's full
    /// name, as libtest and nextest match them. Empty runs every test.
    filters: Vec<String>,
}

impl TestSelection {
    /// The lane's command for `krate` on `os`: `--os-gated os:krate`, or
    /// `test:rust ... -p krate`. `None` when it runs no test of the crate.
    fn of(check: &CheckCommand, krate: &str, os: &str) -> Option<Self> {
        if !runs_any_tests(check) {
            return None;
        }
        let words: Vec<&str> = check.command.split_whitespace().collect();
        let gated = format!("{os}:{krate}");
        let os_gated = words
            .windows(2)
            .any(|pair| pair[0] == "--os-gated" && pair[1] == gated)
            || words.contains(&format!("--os-gated={gated}").as_str());
        let named = words.windows(2).any(|pair| pair == ["-p", krate]);
        if !os_gated && !named {
            return None;
        }
        let filters = match words.iter().position(|word| *word == "--") {
            Some(at) => words[at + 1..]
                .iter()
                .filter(|word| !word.starts_with('-'))
                .map(|word| word.to_string())
                .collect(),
            None => Vec::new(),
        };
        Some(Self {
            lib_only: os_gated || words.contains(&"--lib"),
            filters,
        })
    }

    /// Whether the lane builds a target of this kind at all.
    fn compiles(&self, root: RootKind) -> bool {
        root == RootKind::Lib || (!self.lib_only && matches!(root, RootKind::Bin | RootKind::Test))
    }

    /// Whether the lane runs the tests at `test_path` in a target of this kind.
    fn runs(&self, root: RootKind, test_path: &str) -> bool {
        self.compiles(root)
            && (self.filters.is_empty()
                || self
                    .filters
                    .iter()
                    .any(|filter| test_path.contains(filter.as_str())))
    }
}

/// The main lanes that compile a gated file on `os`, from the checks that
/// apply to that file alone (`applicable`).
fn file_lanes(
    checks: &HashMap<String, CheckCommand>,
    applicable: &HashSet<String>,
    os: &str,
) -> Vec<String> {
    let mut lanes: Vec<String> = applicable
        .iter()
        .filter(|name| {
            checks.get(*name).is_some_and(|check| {
                matches!(check.when, CheckWhen::Main)
                    && check
                        .verdict_platforms
                        .as_ref()
                        .is_some_and(|platforms| platforms.iter().any(|platform| platform == os))
            })
        })
        .cloned()
        .collect();
    lanes.sort();
    lanes
}

/// The lanes to request for a file: the ones that run its tests when it has
/// tests some lane runs, otherwise its compile and lint lanes, otherwise any
/// lane that compiles it.
fn recommended_for(file: &GapFile, checks: &HashMap<String, CheckCommand>) -> Vec<String> {
    if file.tests && !file.runners.is_empty() {
        return file.runners.clone();
    }
    let compile: Vec<String> = file
        .lanes
        .iter()
        .filter(|lane| {
            checks
                .get(*lane)
                .is_some_and(|check| !runs_any_tests(check))
        })
        .cloned()
        .collect();
    if compile.is_empty() {
        file.lanes.clone()
    } else {
        compile
    }
}

/// What [`platform_gaps`] reads at the head.
pub(crate) struct HeadTree<'a> {
    /// The head's files.
    pub(crate) read: &'a dyn ReadSource,
    /// The `.rs` files directly in a directory.
    pub(crate) list: &'a dyn Fn(&str) -> Vec<String>,
}

/// The gaps of a change: `patch` is its `--git` diff, `tree` the head, and
/// `applicable_to` the checks that apply to a set of changed files. A crate
/// root the walk cannot read contributes nothing.
pub(crate) fn platform_gaps(
    patch: &str,
    tree: &HeadTree<'_>,
    checks: &HashMap<String, CheckCommand>,
    applicable_to: &dyn Fn(&[String]) -> HashSet<String>,
) -> Vec<PlatformGap> {
    let changed: Vec<ChangedLines> = cairn_core_base::jj::parse_changed_lines(patch)
        .into_iter()
        .filter(|(path, _)| path.ends_with(".rs"))
        .collect();
    if changed.is_empty() {
        return Vec::new();
    }
    let read = tree.read;
    let exists = |path: &str| read.read(path).is_some();
    let files: Vec<&str> = changed.iter().map(|(path, _)| path.as_str()).collect();
    let roots = crate_roots(&files, &exists, tree.list);
    let mut gaps = Vec::new();
    for os in GATED_OSES {
        let mut hits = Vec::new();
        for (root, kind) in &roots {
            match gated_spans(root, os, read) {
                Ok(spans) => hits.extend(gated_hits(&changed, &spans, *kind)),
                Err(error) => log::debug!("platform gaps: {root} unwalkable for {os}: {error}"),
            }
        }
        let mut gap_files: Vec<GapFile> = Vec::new();
        for hit in &hits {
            let dir = crate_dir(&hit.file, &exists);
            let krate = dir
                .and_then(|dir| read.read(&under(dir, "Cargo.toml")))
                .and_then(|manifest| package_name(&manifest));
            let selection = |lane: &str| {
                let check = checks.get(lane)?;
                TestSelection::of(check, krate.as_deref()?, os)
            };
            // A test lane answers only for targets its selection builds; its
            // impact gate firing on the file is not that.
            let lanes: Vec<String> =
                file_lanes(checks, &applicable_to(std::slice::from_ref(&hit.file)), os)
                    .into_iter()
                    .filter(|lane| {
                        checks.get(lane).is_some_and(|check| !runs_any_tests(check))
                            || selection(lane).is_some_and(|selection| selection.compiles(hit.root))
                    })
                    .collect();
            let runners: Vec<String> = if hit.tests {
                lanes
                    .iter()
                    .filter(|lane| {
                        selection(lane)
                            .is_some_and(|selection| selection.runs(hit.root, &hit.test_path))
                    })
                    .cloned()
                    .collect()
            } else {
                Vec::new()
            };
            let merge = |into: &mut Vec<String>, from: Vec<String>| {
                into.extend(from);
                into.sort();
                into.dedup();
            };
            // Keyed by target too: the same module file reached from the lib
            // and from a bin is compiled, and answered, once per target.
            let target = hit.root.label();
            match gap_files.iter_mut().find(|file| {
                file.file == hit.file && file.module == hit.module && file.target == target
            }) {
                Some(known) => {
                    known.tests |= hit.tests;
                    merge(&mut known.lanes, lanes);
                    merge(&mut known.runners, runners);
                }
                None => gap_files.push(GapFile {
                    file: hit.file.clone(),
                    module: hit.module.clone(),
                    target: target.to_string(),
                    tests: hit.tests,
                    lanes,
                    runners,
                    recommended: Vec::new(),
                    answered_by: None,
                }),
            }
        }
        for file in &mut gap_files {
            file.recommended = recommended_for(file, checks);
        }
        if !gap_files.is_empty() {
            gaps.push(PlatformGap {
                os: os.to_string(),
                files: gap_files,
                answered: false,
            });
        }
    }
    gaps
}

/// The files' labels, each said once: a module file open in two targets is
/// one name to a reader, after accounting has kept the targets apart.
fn named_files(files: &[&GapFile], label: impl Fn(&GapFile) -> String) -> String {
    let mut labels: Vec<String> = Vec::new();
    for file in files {
        let label = label(file);
        if !labels.contains(&label) {
            labels.push(label);
        }
    }
    let more = labels.len().saturating_sub(NAMED_FILES);
    labels.truncate(NAMED_FILES);
    if more > 0 {
        labels.push(format!("and {more} more"));
    }
    labels.join(", ")
}

fn with_module(file: &str, module: &str) -> String {
    if module.is_empty() {
        file.to_string()
    } else {
        format!("{file} ({module})")
    }
}

fn full_path(file: &GapFile) -> String {
    with_module(&file.file, &file.module)
}

fn file_name(file: &GapFile) -> String {
    let name = file.file.rsplit('/').next().unwrap_or(&file.file);
    with_module(name, &file.module)
}

/// The files some lane compiles, and the ones none does.
fn by_coverage(gap: &PlatformGap) -> (Vec<&GapFile>, Vec<&GapFile>) {
    gap.files.iter().partition(|file| !file.lanes.is_empty())
}

fn tests_clause(files: &[&GapFile]) -> &'static str {
    if !files.iter().any(|file| file.tests) {
        ""
    } else if files
        .iter()
        .any(|file| file.tests && file.runners.is_empty())
    {
        ", including tests no lane is known to run"
    } else {
        ", including tests"
    }
}

/// A lane's verdict on the head: its settled state and the citation suffix
/// of the observation it came from.
pub(crate) struct LaneVerdict {
    pub(crate) state: String,
    pub(crate) citation: String,
}

/// The handoff notice's lines for `gap`, answered against `verdict` (each
/// lane's verdict on the head, if any): one line naming the verdicts that
/// answer it when every file is answered, otherwise a line for the files a
/// lane compiles and one for the files none does, naming only the files still
/// unanswered.
pub(crate) fn notice_lines(
    gap: &PlatformGap,
    verdict: &dyn Fn(&str) -> Option<LaneVerdict>,
) -> Vec<String> {
    let os = os_label(&gap.os);
    let mut gap = gap.clone();
    gap.answer(&|lane| verdict(lane).is_some());
    let Some(open) = gap.unanswered() else {
        let verdicts = gap
            .answered_by()
            .iter()
            .filter_map(|lane| {
                verdict(lane).map(|verdict| format!("{lane} {}{}", verdict.state, verdict.citation))
            })
            .collect::<Vec<_>>()
            .join(", ");
        return vec![format!(
            "- {os}-only code changed: {verdicts} on this head."
        )];
    };
    let (covered, uncovered) = by_coverage(&open);
    let mut lines = Vec::new();
    if !covered.is_empty() {
        let owned: Vec<GapFile> = covered.iter().map(|file| (*file).clone()).collect();
        let lanes = union(&owned, |file| &file.lanes);
        let recommended = union(&owned, |file| &file.recommended);
        let requests = recommended
            .iter()
            .map(|lane| format!("{{suite:\"{lane}\"}}"))
            .collect::<Vec<_>>()
            .join(" and ");
        let wait = if recommended.len() == 1 {
            "the request URI"
        } else {
            "each request URI"
        };
        lines.push(format!(
            "- {os}-only code changed, compiled by no branch lane: {}{}. \
             First verdict: main's {} after merge. \
             To answer it on this head now: append {requests} to cairn:~/checks, then waitFor {wait}.",
            named_files(&covered, full_path),
            tests_clause(&covered),
            lanes.join(", "),
        ));
    }
    if !uncovered.is_empty() {
        lines.push(format!(
            "- {os}-only code changed, compiled by no lane on any cadence: {}. \
             Nothing will verify it before or after merge.",
            named_files(&uncovered, full_path)
        ));
    }
    lines
}

/// The agent merge reply's lines for a recorded gap's unanswered files.
pub(crate) fn merge_lines(gap: &PlatformGap) -> Vec<String> {
    let Some(open) = gap.unanswered() else {
        return Vec::new();
    };
    let os = os_label(&gap.os);
    let (covered, uncovered) = by_coverage(&open);
    let mut lines = Vec::new();
    if !covered.is_empty() {
        let owned: Vec<GapFile> = covered.iter().map(|file| (*file).clone()).collect();
        let lanes = union(&owned, |file| &file.lanes);
        let verb = if lanes.len() == 1 { "is" } else { "are" };
        lines.push(format!(
            "- {os}-only code merged with no {os} verdict on this head: {}; main's {} {verb} its first.",
            named_files(&covered, file_name),
            lanes.join(", ")
        ));
    }
    if !uncovered.is_empty() {
        lines.push(format!(
            "- {os}-only code merged with no {os} verdict on this head: {}; no lane on any cadence compiles it.",
            named_files(&uncovered, file_name)
        ));
    }
    lines
}

/// The range whose gaps a job's lanes describe: at `head`, the plan its wave
/// recorded there, else the range its statuses were last projected for when
/// that range is at `head`; without a head, the retired plan, else that
/// projected range. Never the live branch: after a landing it can point at
/// what landed, and the fork point of a head its target now contains is the
/// head itself.
pub(crate) fn job_range(
    head: Option<&str>,
    plan: Option<(String, String)>,
    projected: Option<(String, String)>,
) -> Option<(String, String)> {
    let range = match head {
        Some(head) => plan
            .filter(|(planned, _)| planned == head)
            .or_else(|| projected.filter(|(projected, _)| projected == head)),
        None => plan.or(projected),
    };
    range.filter(|(head, base)| head != base)
}

#[cfg(test)]
mod tests;
