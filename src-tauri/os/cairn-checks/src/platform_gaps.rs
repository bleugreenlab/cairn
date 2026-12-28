use cairn_cfg_gates::{gated_spans, GatedSpan, ReadSource};
use cairn_common::wire_vocabulary::PlatformSpec;
use cairn_config::project_settings::{CheckCommand, CheckWhen};
use std::collections::{HashMap, HashSet};

pub const GATED_OSES: [&str; 2] = ["macos", "windows"];

const NAMED_FILES: usize = 3;

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlatformGap {
    pub os: String,
    pub files: Vec<GapFile>,
    #[serde(default)]
    pub answered: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct GapFile {
    pub file: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub module: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub target: String,
    #[serde(default)]
    pub tests: bool,
    #[serde(default)]
    pub lanes: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub runners: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub recommended: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub answered_by: Option<String>,
}

impl GapFile {
    pub fn answering(&self) -> &[String] {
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
    pub fn answer(&mut self, has_verdict: &dyn Fn(&str) -> bool) {
        for file in &mut self.files {
            file.answered_by = file
                .answering()
                .iter()
                .find(|lane| has_verdict(lane))
                .cloned();
        }
        self.answered = self.files.iter().all(|file| file.answered_by.is_some());
    }

    pub fn unanswered(&self) -> Option<PlatformGap> {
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

    pub fn answered_by(&self) -> Vec<String> {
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

pub fn os_label(os: &str) -> &str {
    match os {
        "macos" => "macOS",
        "windows" => "Windows",
        other => other,
    }
}

pub type ChangedLines = (String, Vec<(u32, u32)>);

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

const ROOT_DIRS: [&str; 4] = ["tests", "examples", "benches", "src/bin"];

fn is_target_root(rel: &str) -> bool {
    match rel.split_once('/') {
        Some((_, rest)) => rest == "main.rs",
        None => rel.ends_with(".rs"),
    }
}

pub fn crate_roots(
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
                let root_dir = under(dir, root_dir);
                for root in list(&root_dir) {
                    if is_target_root(relative(&root, &root_dir)) {
                        push(root, dir);
                    }
                }
            }
        }
    }
    roots
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RootKind {
    Lib,
    Bin,
    Test,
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

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct GatedHit {
    pub os: String,
    pub file: String,
    pub module: String,
    pub tests: bool,
    pub root: RootKind,
    pub root_selects_tests: bool,
    pub test_path: String,
}

pub fn gated_hits(changed: &[ChangedLines], spans: &[GatedSpan], root: RootKind) -> Vec<GatedHit> {
    let root_selects_tests = spans.iter().any(GatedSpan::selects_tests);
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
                    root_selects_tests,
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct TestSelection {
    os_gated: bool,
    lib_only: bool,
    filters: Vec<String>,
}

impl TestSelection {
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
            os_gated,
            lib_only: words.contains(&"--lib"),
            filters,
        })
    }

    fn compiles(&self, root: RootKind, root_selects_tests: bool) -> bool {
        match root {
            RootKind::Lib => true,
            RootKind::Test if self.os_gated => root_selects_tests,
            RootKind::Bin if self.os_gated => false,
            RootKind::Bin | RootKind::Test => !self.lib_only,
            RootKind::Other => false,
        }
    }

    fn runs(&self, root: RootKind, root_selects_tests: bool, test_path: &str) -> bool {
        self.compiles(root, root_selects_tests)
            && (self.filters.is_empty()
                || self
                    .filters
                    .iter()
                    .any(|filter| test_path.contains(filter.as_str())))
    }
}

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
                    && check.verdict_platforms.as_ref().is_some_and(|platforms| {
                        platforms
                            .iter()
                            .any(|platform| PlatformSpec::of(platform).os == os)
                    })
            })
        })
        .cloned()
        .collect();
    lanes.sort();
    lanes
}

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

pub struct HeadTree<'a> {
    pub read: &'a dyn ReadSource,
    pub list: &'a dyn Fn(&str) -> Vec<String>,
}

pub fn platform_gaps(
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
            let lanes: Vec<String> =
                file_lanes(checks, &applicable_to(std::slice::from_ref(&hit.file)), os)
                    .into_iter()
                    .filter(|lane| {
                        checks.get(lane).is_some_and(|check| !runs_any_tests(check))
                            || selection(lane).is_some_and(|selection| {
                                selection.compiles(hit.root, hit.root_selects_tests)
                            })
                    })
                    .collect();
            let runners: Vec<String> = if hit.tests {
                lanes
                    .iter()
                    .filter(|lane| {
                        selection(lane).is_some_and(|selection| {
                            selection.runs(hit.root, hit.root_selects_tests, &hit.test_path)
                        })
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

pub struct LaneVerdict {
    pub state: String,
    pub citation: String,
}

pub fn notice_lines(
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

pub fn merge_lines(gap: &PlatformGap) -> Vec<String> {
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

pub fn job_range(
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
