use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::failure::{compile_failure, CompileFailure, CompileFingerprint, CompileTargets};
use crate::incident_evidence::open_repair_for_observation;
use crate::inputs::{ResolvedInputs, RustCompileProof, TreeBlobs, TreeSnapshot, WitnessedBlobs};
use crate::main_ancestry::first_parent_ancestry;
use cairn_core_base::jj::{self, JjEnv};
use cairn_core_base::storage::LocalDb;

use super::{candidates, policy, Candidate};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[doc(hidden)]
pub struct CompileHoldReason {
    pub merge_base: String,
    pub observed_commit: String,
    pub observation_id: String,
    pub observation: String,
    pub repair: Option<String>,
    pub fingerprint: CompileFingerprint,
}

impl CompileHoldReason {
    #[doc(hidden)]
    pub fn line(&self) -> String {
        let crates = self
            .fingerprint
            .crates
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ");
        let diagnostic = self.fingerprint.diagnostics.first();
        let signature = diagnostic
            .map(|d| format!(", {}: {}", d.code, d.message))
            .unwrap_or_default();
        let site = diagnostic
            .and_then(|d| d.sites.first())
            .map(|(path, line, column)| format!(" at {path}:{line}:{column}"))
            .unwrap_or_default();
        let short = &self.observed_commit[..self.observed_commit.len().min(12)];
        let repair = self
            .repair
            .as_deref()
            .map(|uri| format!("; [open repair]({uri})"))
            .unwrap_or_default();
        format!(
            "Held: main does not compile at {short}, and this branch carries the same break \
            ({crates}{signature}{site}; [observation]({}){repair}). Nothing to fix on this branch. \
            Cairn rechecks the hold when main records new compile evidence or the repair closes.",
            self.observation
        )
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct LaneProof {
    pub platforms: BTreeSet<String>,
    pub compile: RustCompileProof,
}

impl LaneProof {
    pub fn observed(platforms: BTreeSet<String>, crates: &BTreeSet<String>) -> Self {
        Self {
            platforms,
            compile: RustCompileProof {
                crates: crates.clone(),
                lib_tests: crates.clone(),
                all_targets: crates.clone(),
                replays: None,
            },
        }
    }
}

#[doc(hidden)]
pub struct Evaluation<'a> {
    pub db: &'a LocalDb,
    pub project: &'a str,
    pub project_key: &'a str,
    pub evidence_lanes: &'a BTreeSet<String>,
    pub jj: &'a JjEnv,
    pub repository: &'a Path,
    pub head: &'a str,
    pub default_tip: &'a str,
    pub now_ms: i64,
}

struct Witness {
    row: usize,
    fingerprint: CompileFingerprint,
    targets: CompileTargets,
}

#[doc(hidden)]
pub enum CompileMatch<'a> {
    Admission(Option<&'a CompileFingerprint>),
    ObservedResult(&'a CompileFingerprint),
}

#[derive(Default)]
#[doc(hidden)]
pub struct Assessment {
    pub held: HashMap<String, CompileHoldReason>,
    pub unreadable: BTreeMap<String, String>,
}

#[doc(hidden)]
pub async fn evaluate(
    context: Evaluation<'_>,
    lanes: &HashMap<String, LaneProof>,
    mode: CompileMatch<'_>,
) -> Result<HashMap<String, CompileHoldReason>, String> {
    assess(context, lanes, mode)
        .await
        .map(|assessment| assessment.held)
}

#[doc(hidden)]
pub async fn assess(
    context: Evaluation<'_>,
    lanes: &HashMap<String, LaneProof>,
    mode: CompileMatch<'_>,
) -> Result<Assessment, String> {
    if lanes.is_empty() {
        return Ok(Assessment::default());
    }
    let repository = context.repository.to_owned();
    let jj = context.jj.clone();
    let head = context.head.to_string();
    let main = context.default_tip.to_string();
    let (base, ancestry) = tokio::task::spawn_blocking(move || {
        let jj = jj.pin_immutable_read(&repository, &[&head, &main])?;
        let bases = jj::merge_bases(&jj, &repository, &head, &main)?;
        let [base] = bases.as_slice() else {
            return Err("main and the sealed head do not have a unique merge-base".into());
        };
        let chain = first_parent_ancestry(&jj, &repository, &main)?;
        let base_depth = chain
            .depth(base)
            .ok_or("the merge-base is not on the retained first-parent main chain")?;
        let mut ancestry = chain
            .commits()
            .filter_map(|commit| chain.depth(commit).map(|depth| (depth, commit)))
            .filter(|(depth, _)| *depth >= base_depth)
            .collect::<Vec<_>>();
        ancestry.sort_unstable();
        Ok::<_, String>((
            base.clone(),
            ancestry
                .into_iter()
                .map(|(_, commit)| commit.to_string())
                .collect::<Vec<_>>(),
        ))
    })
    .await
    .map_err(|error| error.to_string())??;
    let observations = candidates(
        context.db,
        context.project,
        context.evidence_lanes,
        &ancestry,
        context.now_ms,
    )
    .await
    .map_err(|error| error.to_string())?;
    let repository = context.repository.to_owned();
    let jj = context.jj.clone();
    let (comparison_tree, signature) = match mode {
        CompileMatch::Admission(signature) => (context.head, signature),
        CompileMatch::ObservedResult(signature) => (base.as_str(), Some(signature)),
    };
    let comparison_tree = comparison_tree.to_owned();
    let (observations, failures, unread, pass_crates) = tokio::task::spawn_blocking(move || {
        let mut failures = Vec::new();
        let mut unread: Vec<(usize, CompileTargets, String)> = Vec::new();
        let mut by_commit: HashMap<&str, Vec<(usize, CompileFailure)>> = HashMap::new();
        for (idx, row) in observations
            .iter()
            .enumerate()
            .filter(|(_, row)| !row.passed)
        {
            if let Some(failure) = raw_failure_for_row(row) {
                by_commit
                    .entry(&row.commit)
                    .or_default()
                    .push((idx, failure));
            }
        }
        for (commit, rows) in by_commit {
            let read = jj::tree_entries(&jj, &repository, commit).and_then(|entries| {
                let changes =
                    jj::immutable_changed_paths(&jj, &repository, commit, &comparison_tree)?;
                Ok((entries, changes))
            });
            let (entries, changes) = match read {
                Ok(read) => read,
                Err(error) => {
                    unread.extend(
                        rows.into_iter()
                            .map(|(idx, failure)| (idx, failure.targets, error.clone())),
                    );
                    continue;
                }
            };
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            let blobs = WitnessedBlobs::new(&blobs);
            let tree = TreeSnapshot::new(Some(&entries), &blobs);
            let inputs = ResolvedInputs::rust_for_tree(&tree);
            if blobs.any_failed() {
                let error = format!("the Rust inputs of {commit} could not all be read");
                unread.extend(
                    rows.iter()
                        .map(|(idx, failure)| (*idx, failure.targets.clone(), error.clone())),
                );
            }
            for (idx, failure) in rows {
                let packages = match &observations[idx].evidence {
                    Some(crate::failure::StoredCompileEvidence::Failed {
                        cargo_packages, ..
                    }) => cargo_packages.clone(),
                    _ => crate::failure::reported_cargo_packages(&observations[idx].output),
                };
                let Some(fingerprint) =
                    normalize_fingerprint(failure.fingerprint, &entries, &inputs, &packages)
                else {
                    continue;
                };
                if unchanged_compile_inputs(
                    &inputs,
                    &fingerprint.crates,
                    &fingerprint_sites(&fingerprint),
                    &changes,
                ) {
                    failures.push(Witness {
                        row: idx,
                        fingerprint,
                        targets: failure.targets,
                    });
                }
            }
        }
        let relevant_commands = failures
            .iter()
            .filter_map(|failure| match &observations[failure.row].evidence {
                Some(crate::failure::StoredCompileEvidence::Failed { command, .. }) => {
                    Some(command.as_str())
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let pass_crates = compile_pass_crates(&jj, &repository, &observations, &relevant_commands);
        (observations, failures, unread, pass_crates)
    })
    .await
    .map_err(|error| error.to_string())?;
    let depth = ancestry
        .iter()
        .enumerate()
        .map(|(depth, commit)| (commit.as_str(), depth))
        .collect::<BTreeMap<_, _>>();
    let passes = observations
        .iter()
        .filter(|row| row.passed)
        .collect::<Vec<_>>();
    let mut grouped = BTreeMap::<_, Vec<_>>::new();
    for witnessed in &failures {
        grouped
            .entry(&witnessed.fingerprint)
            .or_default()
            .push(witnessed);
    }
    let command_of = |row: usize| match &observations[row].evidence {
        Some(crate::failure::StoredCompileEvidence::Failed { command, .. }) => {
            Some(command.as_str())
        }
        _ => None,
    };
    let mut held = HashMap::new();
    for (name, lane) in lanes {
        if lane.platforms.is_empty() {
            continue;
        }
        let viable = lane
            .platforms
            .iter()
            .map(String::as_str)
            .collect::<BTreeSet<_>>();
        for (fingerprint, witnesses) in &grouped {
            if signature.is_some_and(|wanted| wanted != *fingerprint) {
                continue;
            }
            let group = witnesses
                .iter()
                .filter(|witness| {
                    policy::reaches(&witness.targets, command_of(witness.row), &lane.compile)
                })
                .map(|witness| &observations[witness.row])
                .collect::<Vec<_>>();
            if group.is_empty() {
                continue;
            }
            let covered =
                policy::covered_platforms(&group, &passes, &depth, &viable, |pass, failed| {
                    pass_covers(pass, failed, &fingerprint.crates, &pass_crates)
                });
            if covered.len() != viable.len() {
                continue;
            }
            let Some(source) = covered.values().copied().min_by_key(|row| {
                (
                    depth[row.commit.as_str()],
                    std::cmp::Reverse(row.ran_at),
                    row.id.as_str(),
                )
            }) else {
                continue;
            };
            let uri = if source.number > 0 {
                cairn_uri::build_project_check_observation_uri(context.project_key, source.number)
            } else {
                format!(
                    "cairn://p/{}/check-observations/{}",
                    context.project_key,
                    source.handle.as_deref().unwrap_or(&source.id)
                )
            };
            let repair = open_repair_for_observation(context.db, context.project, &source.id, &uri)
                .await
                .map_err(|error| error.to_string())?;
            held.insert(
                name.clone(),
                CompileHoldReason {
                    merge_base: base.clone(),
                    observed_commit: source.commit.clone(),
                    observation_id: source.id.clone(),
                    observation: uri,
                    repair,
                    fingerprint: (*fingerprint).clone(),
                },
            );
            break;
        }
    }
    let unreadable = lanes
        .iter()
        .filter(|(name, lane)| !lane.platforms.is_empty() && !held.contains_key(*name))
        .filter_map(|(name, lane)| {
            let (_, _, error) = unread.iter().find(|(row, targets, _)| {
                policy::reaches(targets, command_of(*row), &lane.compile)
            })?;
            Some((name.clone(), error.clone()))
        })
        .collect();
    Ok(Assessment { held, unreadable })
}

pub fn fingerprint_sites(fingerprint: &CompileFingerprint) -> BTreeSet<String> {
    fingerprint
        .diagnostics
        .iter()
        .flat_map(|d| d.sites.iter().map(|(path, _, _)| path.clone()))
        .collect()
}

pub fn unchanged_compile_inputs(
    inputs: &ResolvedInputs,
    crates: &BTreeSet<String>,
    sites: &BTreeSet<String>,
    changes: &[String],
) -> bool {
    let Some(mut roots) = inputs.diagnostic_crate_roots(
        crates.iter().map(String::as_str),
        sites.iter().map(String::as_str),
    ) else {
        return false;
    };
    let Some(dependencies) = inputs.rust_dependency_roots(crates.iter().map(String::as_str)) else {
        return false;
    };
    roots.extend(dependencies);
    !policy::touches_compile_inputs(changes, &roots, sites)
}

pub fn compile_pass_crates(
    jj: &JjEnv,
    repository: &Path,
    observations: &[Candidate],
    relevant_commands: &BTreeSet<&str>,
) -> HashMap<String, BTreeSet<String>> {
    let mut pass_crates = HashMap::new();
    for row in observations.iter().filter(|row| row.passed) {
        let Some(crate::failure::StoredCompileEvidence::Passed {
            command,
            compiled_crates,
        }) = &row.evidence
        else {
            continue;
        };
        if !relevant_commands.contains(command.as_str()) {
            continue;
        }
        if !compiled_crates.is_empty() {
            pass_crates.insert(row.id.clone(), compiled_crates.clone());
        }
        let Ok(entries) = jj::tree_entries(jj, repository, &row.commit) else {
            continue;
        };
        let blobs = TreeBlobs { jj, repository };
        let tree = TreeSnapshot::new(Some(&entries), &blobs);
        let inputs = ResolvedInputs::rust_for_tree(&tree);
        if let Some(crates) = crate::selection::command_compiled_crates(command, &inputs, &tree) {
            pass_crates
                .entry(row.id.clone())
                .or_default()
                .extend(crates);
        }
    }
    pass_crates
}

pub fn pass_covers(
    pass: &Candidate,
    failed: &Candidate,
    crates: &BTreeSet<String>,
    pass_crates: &HashMap<String, BTreeSet<String>>,
) -> bool {
    pass.lane == failed.lane
        && pass_crates
            .get(&pass.id)
            .is_some_and(|built| crates.is_subset(built))
        && matches!((&pass.evidence, &failed.evidence),
            (Some(crate::failure::StoredCompileEvidence::Passed { command: pass, .. }),
             Some(crate::failure::StoredCompileEvidence::Failed { command: failed, .. })) if pass == failed)
}

fn raw_failure_for_row(row: &Candidate) -> Option<CompileFailure> {
    match &row.evidence {
        Some(evidence) => evidence.failure(),
        None if row.output.chars().count() < crate::failure::OUTPUT_TAIL_CHARS
            && !row.output.contains('…') =>
        {
            compile_failure(&row.output, |path| Some(path.to_string()))
        }
        None => None,
    }
}

pub fn normalize_fingerprint(
    mut fingerprint: CompileFingerprint,
    entries: &[(String, String)],
    inputs: &ResolvedInputs,
    packages: &BTreeSet<(String, String)>,
) -> Option<CompileFingerprint> {
    let resolve = source_resolver(entries, inputs, packages);
    fingerprint.diagnostics = fingerprint
        .diagnostics
        .into_iter()
        .map(|mut diagnostic| {
            diagnostic.sites = diagnostic
                .sites
                .into_iter()
                .map(|(path, line, col)| Some((resolve(&path)?, line, col)))
                .collect::<Option<Vec<_>>>()?;
            diagnostic.sites.sort_unstable();
            diagnostic.sites.dedup();
            Some(diagnostic)
        })
        .collect::<Option<BTreeSet<_>>>()?;
    Some(fingerprint)
}

pub fn source_resolver<'a>(
    entries: &'a [(String, String)],
    inputs: &ResolvedInputs,
    packages: &BTreeSet<(String, String)>,
) -> impl Fn(&str) -> Option<String> + 'a {
    let measured_roots = packages
        .iter()
        .filter_map(|(name, absolute)| {
            let root = inputs.rust_crate_root(name)?.trim_end_matches('/');
            let prefix = absolute.strip_suffix(root)?;
            prefix.ends_with('/').then(|| prefix.to_owned())
        })
        .collect::<BTreeSet<_>>();
    move |path: &str| {
        if let Some(relative) = normalize_source_path(path, None, entries) {
            return Some(relative);
        }
        let matches = measured_roots
            .iter()
            .filter_map(|root| normalize_source_path(path, Some(root), entries))
            .collect::<BTreeSet<_>>();
        (matches.len() == 1)
            .then(|| matches.into_iter().next())
            .flatten()
    }
}

#[doc(hidden)]
pub fn normalize_source_path(
    reported: &str,
    measured_workspace: Option<&str>,
    entries: &[(String, String)],
) -> Option<String> {
    let reported = reported.replace('\\', "/");
    let absolute = reported.starts_with('/') || reported.as_bytes().get(1) == Some(&b':');
    let relative = if absolute {
        let root = measured_workspace?.replace('\\', "/");
        reported
            .strip_prefix(root.trim_end_matches('/'))?
            .strip_prefix('/')?
    } else {
        reported.strip_prefix("./").unwrap_or(&reported)
    };
    if relative
        .split('/')
        .any(|part| part.is_empty() || part == "." || part == "..")
    {
        return None;
    }
    let mut options = vec![relative.to_string()];
    if !absolute {
        options.push(format!("src-tauri/{relative}"));
    }
    options.retain(|choice| entries.iter().any(|(path, _)| path == choice));
    match options.as_slice() {
        [path] => Some(path.clone()),
        _ => None,
    }
}
