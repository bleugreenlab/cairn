//! Which merge queue lanes a candidate needs, and which pool runs them.
//!
//! The answer is read off the declared check inputs alone, the same selectors
//! the check cadences key verdicts on: a lane applies when its check carries a
//! `mergeQueue` block and its inputs intersect the candidate's diff against
//! the base (old and new path of every rename both count). The base config is
//! planned on the base tree and the candidate config on the candidate tree,
//! and the lanes are their union, so a candidate cannot waive a lane its base
//! requires.
//!
//! A candidate runs in Pool M only when every lane it needs is `fast`, every
//! queue check's inputs resolved, and both configs read in full; anything
//! unproven is Pool H. A change to a barrier path or to the checks contract
//! itself runs alone. A platform lane runs when a changed path matches its
//! declared `paths`, or, with `cfg`, when a Rust change inside its inputs
//! touches code gated to its OS ([`cairn_cfg_gates::changes_touch_os`], or a
//! file a crate's module tree gates whole); a detector that cannot answer
//! counts as triggered.

use std::cell::{Cell, RefCell};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;
use std::time::Duration;

use cairn_db::storage::merge_queue::Pool;
use serde::{Deserialize, Serialize};

use super::planner::EntryScope;
use crate::config::project_settings::{
    checks_contract_from, landing_from, parse_project_settings, CheckCommand, ChecksContract,
    IdentifierRule, LandingRegenerateRule, MergeQueueLaneRole, MergeQueuePlatformTrigger,
    MergeQueueSelection, MergeQueueSettings, ProjectSettingsFile,
};
use crate::execution::inputs::{BlobReader, InputSelector, ResolvedInputs, TreeSnapshot};
use crate::orchestrator::landing::bind::rules_touched;
use crate::orchestrator::landing::path_matches;
use cairn_core_base::jj::GraphFileChange;

const GIT_TIMEOUT: Duration = Duration::from_secs(120);

/// One lane a candidate needs.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScopedLane {
    pub suite: String,
    pub role: MergeQueueLaneRole,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub selection: Option<MergeQueueSelection>,
    /// The OS of a platform lane.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
}

impl ScopedLane {
    /// The lane's key in a batch: the suite, or `suite@platform`.
    pub fn lane_key(&self) -> String {
        match &self.platform {
            Some(platform) => format!("{}@{platform}", self.suite),
            None => self.suite.clone(),
        }
    }
}

/// How far the declared inputs answered for a candidate.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase")]
pub enum LaneProof {
    /// Every input resolved; `lanes` is exactly what the candidate needs.
    Proven,
    /// Every input resolved and no queue lane applies. Not a green verdict:
    /// nothing was judged.
    NoLanes,
    /// Something could not be read or resolved; the lanes listed are those
    /// known to apply, and the candidate runs in Pool H.
    Unproven { reasons: Vec<String> },
}

/// What a candidate's diff needs from the queue.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidateScope {
    /// `None` when unproven, which runs as Pool H and never as Pool M.
    #[serde(with = "pool_text")]
    pub pool: Option<Pool>,
    pub all_scope_barrier: bool,
    /// Sorted.
    pub lanes: Vec<ScopedLane>,
    /// The `landing.identifiers` rules the diff touches.
    pub identifier_rules: BTreeSet<String>,
    pub proof: LaneProof,
    #[serde(default)]
    pub protected_risk: bool,
}

impl CandidateScope {
    /// What the planner reads of a scope.
    pub fn entry_scope(&self) -> EntryScope {
        EntryScope {
            pool: self.pool,
            all_scope_barrier: self.all_scope_barrier,
            identifier_rules: self.identifier_rules.clone(),
            platform_lanes: self
                .lanes
                .iter()
                .filter(|lane| lane.platform.is_some())
                .cloned()
                .collect(),
        }
    }

    /// Whether `other` would run differently: another pool, barrier or lane
    /// set.
    pub fn runs_like(&self, other: &CandidateScope) -> bool {
        self.pool == other.pool
            && self.all_scope_barrier == other.all_scope_barrier
            && self.lanes == other.lanes
    }
}

mod pool_text {
    use super::Pool;

    pub fn serialize<S: serde::Serializer>(pool: &Option<Pool>, s: S) -> Result<S::Ok, S::Error> {
        match pool {
            Some(pool) => s.serialize_some(pool.as_str()),
            None => s.serialize_none(),
        }
    }

    pub fn deserialize<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<Pool>, D::Error> {
        let text: Option<String> = serde::Deserialize::deserialize(d)?;
        text.map(|text| {
            Pool::parse(&text)
                .map_err(|_| serde::de::Error::custom(format!("unknown pool `{text}`")))
        })
        .transpose()
    }
}

/// The config one side of a candidate is classified under.
#[derive(Debug, Clone, Default)]
pub struct ScopeConfig {
    pub checks: ChecksContract,
    pub queue: MergeQueueSettings,
    pub identifiers: Vec<(String, IdentifierRule)>,
    /// `landing.regenerate`, in config order.
    pub regenerate: Vec<LandingRegenerateRule>,
}

impl ScopeConfig {
    pub fn from_settings(file: ProjectSettingsFile) -> Self {
        let landing = landing_from(&file);
        let identifiers = landing
            .identifiers
            .iter()
            .filter_map(|(kind, declared)| {
                declared
                    .rule()
                    .ok()
                    .flatten()
                    .map(|rule| (kind.clone(), rule))
            })
            .collect();
        let queue = file.merge_queue.clone().unwrap_or_default();
        Self {
            checks: checks_contract_from(file).unwrap_or_default(),
            queue,
            identifiers,
            regenerate: landing.regenerate,
        }
    }

    /// The config `tree` carries: the default when it has none, `None` when
    /// it does not read.
    pub(crate) fn in_tree(tree: &GitTree<'_>) -> Option<Self> {
        match tree.text(crate::config::project_source::CONFIG_REL_PATH) {
            Ok(None) => Some(Self::default()),
            Ok(Some(text)) => parse_project_settings(&text)
                .ok()
                .map(|(file, _)| Self::from_settings(file)),
            Err(_) => None,
        }
    }

    /// The checks that carry a `mergeQueue` block: the lanes the queue runs
    /// itself for every candidate.
    pub fn queue_check_names(&self) -> BTreeSet<String> {
        self.checks
            .checks
            .iter()
            .filter(|(_, check)| check.merge_queue.is_some())
            .map(|(name, _)| name.clone())
            .collect()
    }

    fn queue_checks(&self) -> HashMap<String, CheckCommand> {
        self.checks
            .checks
            .iter()
            .filter(|(_, check)| check.merge_queue.is_some())
            .map(|(name, check)| (name.clone(), check.clone()))
            .collect()
    }

    fn contract_eq(&self, other: &ScopeConfig) -> bool {
        self.checks.checks == other.checks.checks
            && self.checks.extra_inputs == other.checks.extra_inputs
            && self
                .checks
                .unsupported
                .keys()
                .eq(other.checks.unsupported.keys())
            && self.queue == other.queue
    }
}

// ── Reading a tree through git ────────────────────────────────────────────────

/// The project's `mergeQueue` settings in its config at `rev`, reading that
/// one file rather than the tree: the default when the file or the block is
/// absent, `Err` when the file does not load.
pub(crate) fn queue_settings_at(
    git_dir: &Path,
    rev: &str,
) -> Result<MergeQueueSettings, SettingsReadError> {
    let path = crate::config::project_source::CONFIG_REL_PATH;
    let listed = git_output(
        git(git_dir).args(["ls-tree", "-z", rev, "--", path]),
        "git ls-tree (merge queue settings)",
    )
    .map_err(SettingsReadError::Git)?;
    let blob = records(&listed).find_map(|record| {
        let (meta, _) = record.split_once('\t')?;
        let mut fields = meta.split(' ');
        let (_mode, kind, oid) = (fields.next()?, fields.next()?, fields.next()?);
        (kind == "blob").then(|| oid.to_string())
    });
    let Some(blob) = blob else {
        return Ok(MergeQueueSettings::default());
    };
    let bytes = git_output(
        git(git_dir).args(["cat-file", "blob", &blob]),
        "git cat-file (merge queue settings)",
    )
    .map_err(SettingsReadError::Git)?;
    let text = String::from_utf8(bytes)
        .map_err(|_| SettingsReadError::Invalid(format!("`{path}` is not UTF-8")))?;
    let (file, _) = parse_project_settings(&text)
        .map_err(|error| SettingsReadError::Invalid(format!("`{path}` does not load: {error}")))?;
    Ok(file.merge_queue.unwrap_or_default())
}

pub fn queue_enabled_at(git_dir: &Path, rev: &str) -> bool {
    queue_settings_at(git_dir, rev).is_ok_and(|settings| settings.enabled)
}

/// Why [`queue_settings_at`] has no settings.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum SettingsReadError {
    /// Git could not read the commit or the file; it may on a retry.
    Git(String),
    /// The file at that commit does not load, and never will.
    Invalid(String),
}

impl SettingsReadError {
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::Git(message) | Self::Invalid(message) => message,
        }
    }
}

fn git(git_dir: &Path) -> std::process::Command {
    let mut command = cairn_platform::env::git();
    command.arg("--git-dir").arg(git_dir);
    command
}

fn git_output(command: &mut std::process::Command, what: &str) -> Result<Vec<u8>, String> {
    let output = cairn_platform::process::bounded_command_output(command, GIT_TIMEOUT, what)?;
    if !output.status.success() {
        return Err(format!(
            "{what} failed: {}",
            String::from_utf8_lossy(&output.stderr).trim()
        ));
    }
    Ok(output.stdout)
}

fn records(bytes: &[u8]) -> impl Iterator<Item = String> + '_ {
    bytes
        .split(|byte| *byte == 0)
        .filter(|record| !record.is_empty())
        .map(|record| String::from_utf8_lossy(record).into_owned())
}

/// Blobs read from a git object database, many per process.
pub(crate) struct GitBlobs<'a> {
    pub git_dir: &'a Path,
}

impl BlobReader for GitBlobs<'_> {
    fn read(&self, ids: &[&str]) -> Result<HashMap<String, Vec<u8>>, String> {
        if ids.is_empty() {
            return Ok(HashMap::new());
        }
        let mut list = tempfile::tempfile().map_err(|error| format!("blob list: {error}"))?;
        {
            use std::io::{Seek, Write};
            for id in ids {
                writeln!(list, "{id}").map_err(|error| format!("blob list: {error}"))?;
            }
            list.rewind()
                .map_err(|error| format!("blob list: {error}"))?;
        }
        let mut command = git(self.git_dir);
        command.args(["cat-file", "--batch"]).stdin(list);
        let out = git_output(&mut command, "git cat-file --batch")?;
        let mut blobs = HashMap::new();
        let mut at = 0;
        while at < out.len() {
            let end = out[at..]
                .iter()
                .position(|byte| *byte == b'\n')
                .map(|offset| at + offset)
                .ok_or("git cat-file --batch ended inside a header")?;
            let header = String::from_utf8_lossy(&out[at..end]).into_owned();
            at = end + 1;
            let fields: Vec<&str> = header.split(' ').collect();
            if fields.last() == Some(&"missing") || fields.last() == Some(&"ambiguous") {
                continue;
            }
            let [id, _kind, size] = fields.as_slice() else {
                return Err(format!("git cat-file --batch printed `{header}`"));
            };
            let size: usize = size
                .parse()
                .map_err(|_| format!("git cat-file --batch printed `{header}`"))?;
            let body = out
                .get(at..at + size)
                .ok_or("git cat-file --batch ended inside a blob")?;
            blobs.insert((*id).to_string(), body.to_vec());
            at += size + 1;
        }
        Ok(blobs)
    }
}

/// One commit's tree, listed once and read through git.
pub(crate) struct GitTree<'a> {
    pub blobs: GitBlobs<'a>,
    pub entries: Vec<(String, String)>,
}

impl<'a> GitTree<'a> {
    pub(crate) fn read(git_dir: &'a Path, rev: &str) -> Result<Self, String> {
        let listed = git_output(
            git(git_dir).args(["ls-tree", "-r", "-z", rev]),
            "git ls-tree (merge queue scope)",
        )?;
        let mut entries: Vec<(String, String)> = records(&listed)
            .filter_map(|record| {
                let (meta, path) = record.split_once('\t')?;
                let mut fields = meta.split(' ');
                let (_mode, kind, oid) = (fields.next()?, fields.next()?, fields.next()?);
                (kind == "blob").then(|| (path.to_string(), oid.to_string()))
            })
            .collect();
        entries.sort();
        Ok(Self {
            blobs: GitBlobs { git_dir },
            entries,
        })
    }

    pub(crate) fn side<'s>(&'s self, config: Option<&'s ScopeConfig>) -> ScopeSide<'s> {
        ScopeSide {
            config,
            entries: &self.entries,
            blobs: &self.blobs,
        }
    }

    pub(crate) fn text(&self, path: &str) -> Result<Option<String>, String> {
        self.side(None).text(path)
    }
}

/// The files `candidate` changes against `base`, renames paired.
pub(crate) fn changes_between(
    git_dir: &Path,
    base: &str,
    candidate: &str,
) -> Result<Vec<GraphFileChange>, String> {
    let listed = git_output(
        git(git_dir).args([
            "diff-tree",
            "-r",
            "-M",
            "-z",
            "--name-status",
            base,
            candidate,
        ]),
        "git diff-tree (merge queue scope)",
    )?;
    let mut fields = records(&listed);
    let mut changes = Vec::new();
    while let Some(status) = fields.next() {
        let change = |path: String, previous_path: Option<String>, status: &str| GraphFileChange {
            path,
            previous_path,
            status: status.to_string(),
            additions: 0,
            deletions: 0,
        };
        let path = fields
            .next()
            .ok_or_else(|| format!("git diff-tree printed `{status}` with no path"))?;
        changes.push(match status.chars().next() {
            Some('R') => {
                let to = fields.next().ok_or_else(|| {
                    format!("git diff-tree printed rename `{path}` with no target")
                })?;
                change(to, Some(path), "renamed")
            }
            Some('C') => {
                let to = fields
                    .next()
                    .ok_or_else(|| format!("git diff-tree printed copy `{path}` with no target"))?;
                change(to, None, "added")
            }
            Some('A') => change(path, None, "added"),
            Some('D') => change(path, None, "deleted"),
            _ => change(path, None, "modified"),
        });
    }
    Ok(changes)
}

/// Classify `candidate` against `base`, reading both through git. `None`
/// for a config that did not read. An error is git failing, which is
/// infrastructure.
pub fn classify(
    git_dir: &Path,
    base: &str,
    candidate: &str,
    base_config: Option<&ScopeConfig>,
    candidate_config: Option<&ScopeConfig>,
) -> Result<CandidateScope, String> {
    let base_tree = GitTree::read(git_dir, base)?;
    let candidate_tree = GitTree::read(git_dir, candidate)?;
    let changes = changes_between(git_dir, base, candidate)?;
    Ok(classify_sides(
        &base_tree.side(base_config),
        &candidate_tree.side(candidate_config),
        &changes,
    ))
}

// ── The classification ───────────────────────────────────────────────────────

/// One side of a candidate: its config and its tree.
pub(crate) struct ScopeSide<'a> {
    pub config: Option<&'a ScopeConfig>,
    pub entries: &'a [(String, String)],
    pub blobs: &'a dyn BlobReader,
}

impl ScopeSide<'_> {
    fn blob(&self, path: &str) -> Option<&str> {
        self.entries
            .binary_search_by(|(listed, _)| listed.as_str().cmp(path))
            .ok()
            .map(|at| self.entries[at].1.as_str())
    }

    fn text(&self, path: &str) -> Result<Option<String>, String> {
        let Some(blob) = self.blob(path) else {
            return Ok(None);
        };
        let mut read = self.blobs.read(&[blob])?;
        let bytes = read
            .remove(blob)
            .ok_or_else(|| format!("`{path}`'s blob {blob} is missing"))?;
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| format!("`{path}` is not UTF-8"))
    }

    /// The crate roots of the package holding `path`: its nearest ancestor
    /// directory with a `Cargo.toml`.
    fn crate_of(&self, path: &str) -> Option<(String, Vec<String>)> {
        let mut dir = path;
        while let Some((parent, _)) = dir.rsplit_once('/') {
            dir = parent;
            if self.blob(&format!("{dir}/Cargo.toml")).is_none() {
                continue;
            }
            let roots = self
                .entries
                .iter()
                .map(|(listed, _)| listed)
                .filter(|listed| {
                    let Some(rest) = listed.strip_prefix(dir).and_then(|r| r.strip_prefix('/'))
                    else {
                        return false;
                    };
                    matches!(rest, "src/lib.rs" | "src/main.rs" | "build.rs")
                        || ["src/bin/", "tests/", "benches/", "examples/"]
                            .iter()
                            .any(|target| {
                                rest.strip_prefix(target).is_some_and(|file| {
                                    file.ends_with(".rs") && !file.contains('/')
                                })
                            })
                })
                .cloned()
                .collect();
            return Some((dir.to_string(), roots));
        }
        None
    }
}

type ModuleSource = Result<Option<String>, String>;

#[derive(Default)]
struct ModuleSources {
    preloaded: RefCell<HashMap<String, Result<(), String>>>,
    files: RefCell<HashMap<String, ModuleSource>>,
}

impl ModuleSources {
    fn text(&self, side: &ScopeSide<'_>, path: &str) -> ModuleSource {
        if path.contains(['\\', ':', '\0'])
            || path.split('/').any(|part| matches!(part, "" | "." | ".."))
        {
            return Err(format!("invalid repository module path: `{path}`"));
        }
        self.files
            .borrow_mut()
            .entry(path.to_string())
            .or_insert_with(|| side.text(path))
            .clone()
    }

    fn preload(&self, side: &ScopeSide<'_>, dir: String) -> Result<(), String> {
        self.preloaded
            .borrow_mut()
            .entry(dir)
            .or_insert_with_key(|dir| self.load_crate(side, dir))
            .clone()
    }

    fn load_crate(&self, side: &ScopeSide<'_>, dir: &str) -> Result<(), String> {
        let prefix = format!("{dir}/");
        let mut cache = self.files.borrow_mut();
        let files: Vec<_> = side
            .entries
            .iter()
            .filter(|(path, _)| {
                path.starts_with(&prefix) && path.ends_with(".rs") && !cache.contains_key(path)
            })
            .collect();
        if files.is_empty() {
            return Ok(());
        }
        let ids: Vec<_> = files.iter().map(|(_, blob)| blob.as_str()).collect();
        let read = side.blobs.read(&ids);
        for (path, blob) in files {
            let source = match &read {
                Ok(blobs) => blobs
                    .get(blob)
                    .ok_or_else(|| format!("`{path}`'s blob {blob} is missing"))
                    .and_then(|bytes| {
                        String::from_utf8(bytes.clone())
                            .map(Some)
                            .map_err(|_| format!("`{path}` is not UTF-8"))
                    }),
                Err(error) => Err(error.clone()),
            };
            cache.insert(path.clone(), source);
        }
        read.map(|_| ())
    }
}

/// Whether some crate's module tree gates the whole of `path` to `os`.
fn gated_whole(
    side: &ScopeSide<'_>,
    path: &str,
    os: &str,
    sources: &ModuleSources,
) -> Result<bool, String> {
    let Some((dir, roots)) = side.crate_of(path) else {
        return Ok(false);
    };
    sources.preload(side, dir)?;
    for root in roots {
        let error = Cell::new(None);
        let read = |file: &str| match sources.text(side, file) {
            Ok(text) => text,
            Err(reason) => {
                error.set(Some(reason));
                None
            }
        };
        let spans = cairn_cfg_gates::gated_spans(&root, os, &read);
        if let Some(error) = error.into_inner() {
            return Err(error);
        }
        let spans = spans?;
        if spans
            .iter()
            .any(|span| span.files.iter().any(|file| file == path))
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether `trigger` fires for `changes`, with `selector` the check's inputs.
fn platform_triggered(
    trigger: &MergeQueuePlatformTrigger,
    selector: &InputSelector,
    changes: &[GraphFileChange],
    base: &ScopeSide<'_>,
    candidate: &ScopeSide<'_>,
    sources: &[ModuleSources; 2],
) -> bool {
    let paths_of = |change: &GraphFileChange| -> Vec<String> {
        std::iter::once(change.path.clone())
            .chain(change.previous_path.clone())
            .collect()
    };
    if changes.iter().any(|change| {
        paths_of(change)
            .iter()
            .any(|path| path_matches(&trigger.paths, path))
    }) {
        return true;
    }
    if !trigger.cfg {
        return false;
    }
    let os = trigger.os.as_str();
    for change in changes {
        let paths = paths_of(change);
        if !paths
            .iter()
            .any(|path| path.ends_with(".rs") && selector.matches(path))
        {
            continue;
        }
        let old_path = change.previous_path.as_deref().unwrap_or(&change.path);
        let old = if change.status == "added" {
            Ok(None)
        } else {
            sources[0].text(base, old_path)
        };
        let new = if change.status == "deleted" {
            Ok(None)
        } else {
            sources[1].text(candidate, &change.path)
        };
        let (Ok(old), Ok(new)) = (old, new) else {
            return true;
        };
        if !matches!(
            cairn_cfg_gates::changes_touch_os(old.as_deref(), new.as_deref(), os),
            Ok(false)
        ) {
            return true;
        }
        for (index, side, path, present) in [
            (0, base, old_path, old.is_some()),
            (1, candidate, change.path.as_str(), new.is_some()),
        ] {
            if present && !matches!(gated_whole(side, path, os, &sources[index]), Ok(false)) {
                return true;
            }
        }
    }
    false
}

/// Classify a candidate from its two sides and the diff between them.
pub(crate) fn classify_sides(
    base: &ScopeSide<'_>,
    candidate: &ScopeSide<'_>,
    changes: &[GraphFileChange],
) -> CandidateScope {
    let mut reasons: Vec<String> = Vec::new();
    let mut lanes: BTreeMap<String, ScopedLane> = BTreeMap::new();
    let changed: Vec<&str> = changes
        .iter()
        .flat_map(|change| {
            std::iter::once(change.path.as_str()).chain(change.previous_path.as_deref())
        })
        .collect();

    let sources = [ModuleSources::default(), ModuleSources::default()];
    for (label, side) in [("base", base), ("candidate", candidate)] {
        let Some(config) = side.config else {
            reasons.push(format!("the {label} config did not read"));
            continue;
        };
        if !config.checks.unsupported.is_empty() {
            reasons.push(format!(
                "the {label} config declares checks this build cannot read: {}",
                config
                    .checks
                    .unsupported
                    .keys()
                    .cloned()
                    .collect::<Vec<_>>()
                    .join(", ")
            ));
        }
        let checks = config.queue_checks();
        let snapshot = TreeSnapshot::new(Some(side.entries), side.blobs);
        let inputs = ResolvedInputs::resolve(&checks, &config.checks.extra_inputs, &snapshot);
        for plan in crate::execution::selection::plan_checks(&checks, &inputs, changes, "") {
            let selector = inputs.for_check(&plan.name);
            if let Some(error) = &plan.config_error {
                reasons.push(format!("{label} check `{}`: {error}", plan.name));
            } else if selector.is_declared() && !selector.narrows() {
                reasons.push(format!(
                    "{label} check `{}`: its inputs did not resolve",
                    plan.name
                ));
            }
            let Some(declared) = checks[&plan.name].merge_queue.as_ref() else {
                continue;
            };
            // A platform lane's declared paths trigger it on their own, inside
            // its inputs or not; its cfg trigger reads only files inside them.
            let needed = match &declared.platform {
                Some(trigger) => {
                    platform_triggered(trigger, selector, changes, base, candidate, &sources)
                }
                None => plan.applies,
            };
            if !needed {
                continue;
            }
            let lane = ScopedLane {
                suite: plan.name.clone(),
                role: declared.lane,
                selection: declared.selection,
                platform: declared.platform.as_ref().map(|trigger| trigger.os.clone()),
            };
            // Both sides may declare the same lane; the stronger requirement
            // stands (heavy over fast, a full selection over none), so a
            // candidate cannot weaken what its base requires.
            lanes
                .entry(lane.lane_key())
                .and_modify(|held| {
                    held.role = held.role.max(lane.role);
                    held.selection = held.selection.max(lane.selection);
                })
                .or_insert(lane);
        }
    }

    let all_scope_barrier = match (base.config, candidate.config) {
        (Some(base), Some(candidate)) => {
            !base.contract_eq(candidate)
                || changed.iter().any(|path| {
                    path_matches(&base.queue.barriers, path)
                        || path_matches(&candidate.queue.barriers, path)
                })
        }
        _ => true,
    };
    let identifier_rules = [base.config, candidate.config]
        .into_iter()
        .flatten()
        .flat_map(|config| rules_touched(changed.iter().copied(), &config.identifiers))
        .collect();

    let lanes: Vec<ScopedLane> = lanes.into_values().collect();
    let (pool, proof) = if !reasons.is_empty() {
        (None, LaneProof::Unproven { reasons })
    } else if lanes.is_empty() {
        (Some(Pool::M), LaneProof::NoLanes)
    } else if lanes
        .iter()
        .all(|lane| lane.role == MergeQueueLaneRole::Fast)
    {
        (Some(Pool::M), LaneProof::Proven)
    } else {
        (Some(Pool::H), LaneProof::Proven)
    };
    CandidateScope {
        protected_risk: changed.iter().any(|path| {
            *path == "src-tauri/verification-specs"
                || path.starts_with("src-tauri/verification-specs/")
                || *path == "spec-manifest.toml"
        }),
        pool,
        all_scope_barrier,
        lanes,
        identifier_rules,
        proof,
    }
}

#[cfg(test)]
mod tests;
