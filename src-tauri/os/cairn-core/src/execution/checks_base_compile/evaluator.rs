//! Prove a main compile break applies to a sealed head before offering work.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::execution::checks::{
    compile_failure, CompileFailure, CompileFingerprint, CompileTargets,
};
use crate::execution::checks_main::first_parent_ancestry;
use crate::execution::inputs::{ResolvedInputs, RustCompileProof, TreeBlobs, TreeSnapshot};
use crate::execution::main_incidents_store::open_repair_for_observation;
use cairn_core_base::jj::{self, JjEnv};
use cairn_core_base::storage::LocalDb;

use super::{candidates, policy, Candidate};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct CompileHoldReason {
    pub(crate) merge_base: String,
    pub(crate) observed_commit: String,
    pub(crate) observation_id: String,
    pub(crate) observation: String,
    pub(crate) repair: Option<String>,
    pub(crate) fingerprint: CompileFingerprint,
}

impl CompileHoldReason {
    pub(crate) fn line(&self) -> String {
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

/// The placement question's viable platforms and what the resolved invocation
/// is certain to build, not the larger impact closure.
#[derive(Clone)]
pub(crate) struct LaneProof {
    pub(crate) platforms: BTreeSet<String>,
    pub(crate) compile: RustCompileProof,
}

impl LaneProof {
    /// A lane that reported failures in `crates` itself, or was held on them,
    /// built whichever of their targets failed.
    pub(crate) fn observed(platforms: BTreeSet<String>, crates: &BTreeSet<String>) -> Self {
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

pub(super) struct Evaluation<'a> {
    pub(super) db: &'a LocalDb,
    pub(super) project: &'a str,
    pub(super) project_key: &'a str,
    pub(super) jj: &'a JjEnv,
    pub(super) repository: &'a Path,
    pub(super) head: &'a str,
    pub(super) default_tip: &'a str,
    pub(super) now_ms: i64,
}

struct Witness {
    row: usize,
    fingerprint: CompileFingerprint,
    targets: CompileTargets,
}

pub(super) enum CompileMatch<'a> {
    Admission(Option<&'a CompileFingerprint>),
    ObservedResult(&'a CompileFingerprint),
}

/// A newer compile pass is relevant only if its sealed invocation is proven
/// to cover the failure's crates in an applicable configuration. The caller
/// derives that proof from the governing command of each measured observation.
pub(super) async fn evaluate(
    context: Evaluation<'_>,
    lanes: &HashMap<String, LaneProof>,
    mode: CompileMatch<'_>,
) -> Result<HashMap<String, CompileHoldReason>, String> {
    if lanes.is_empty() {
        return Ok(HashMap::new());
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
    let observations = candidates(context.db, context.project, &ancestry, context.now_ms)
        .await
        .map_err(|error| error.to_string())?;
    let repository = context.repository.to_owned();
    let jj = context.jj.clone();
    // An observed exact match can answer a potential fix's run. The witness
    // must still apply to the base, but the branch diff only governs admission.
    let (comparison_tree, signature) = match mode {
        CompileMatch::Admission(signature) => (context.head, signature),
        CompileMatch::ObservedResult(signature) => (base.as_str(), Some(signature)),
    };
    let comparison_tree = comparison_tree.to_owned();
    let (observations, failures, pass_crates) = tokio::task::spawn_blocking(move || {
        let mut failures = Vec::new();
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
            let Ok(entries) = jj::tree_entries(&jj, &repository, commit) else {
                continue;
            };
            let Ok(changes) =
                jj::immutable_changed_paths(&jj, &repository, commit, &comparison_tree)
            else {
                continue;
            };
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            let tree = TreeSnapshot::new(Some(&entries), &blobs);
            let inputs = ResolvedInputs::rust_for_tree(&tree);
            for (idx, failure) in rows {
                let packages = match &observations[idx].evidence {
                    Some(super::StoredCompileEvidence::Failed { cargo_packages, .. }) => {
                        cargo_packages.clone()
                    }
                    _ => {
                        crate::execution::checks::reported_cargo_packages(&observations[idx].output)
                    }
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
                Some(super::StoredCompileEvidence::Failed { command, .. }) => {
                    Some(command.as_str())
                }
                _ => None,
            })
            .collect::<BTreeSet<_>>();
        let pass_crates = compile_pass_crates(&jj, &repository, &observations, &relevant_commands);
        (observations, failures, pass_crates)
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
            // Only the rows whose failing targets this lane builds witness
            // the break for it.
            let group = witnesses
                .iter()
                .filter(|witness| {
                    let command = match &observations[witness.row].evidence {
                        Some(super::StoredCompileEvidence::Failed { command, .. }) => {
                            Some(command.as_str())
                        }
                        _ => None,
                    };
                    policy::reaches(&witness.targets, command, &lane.compile)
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
    Ok(held)
}

pub(super) fn fingerprint_sites(fingerprint: &CompileFingerprint) -> BTreeSet<String> {
    fingerprint
        .diagnostics
        .iter()
        .flat_map(|d| d.sites.iter().map(|(path, _, _)| path.clone()))
        .collect()
}

pub(super) fn unchanged_compile_inputs(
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
    // A repair can live in anything the failing crates build against.
    let Some(dependencies) = inputs.rust_dependency_roots(crates.iter().map(String::as_str)) else {
        return false;
    };
    roots.extend(dependencies);
    !policy::touches_compile_inputs(changes, &roots, sites)
}

pub(super) fn compile_pass_crates(
    jj: &JjEnv,
    repository: &Path,
    observations: &[Candidate],
    relevant_commands: &BTreeSet<&str>,
) -> HashMap<String, BTreeSet<String>> {
    let mut pass_crates = HashMap::new();
    for row in observations.iter().filter(|row| row.passed) {
        let Some(super::StoredCompileEvidence::Passed {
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
        // The pass ran the failure's own command, so it built the same
        // target kinds; any crate it compiled is covered.
        if let Some(crates) =
            crate::execution::selection::command_compiled_crates(command, &inputs, &tree)
        {
            pass_crates
                .entry(row.id.clone())
                .or_default()
                .extend(crates);
        }
    }
    pass_crates
}

pub(super) fn pass_covers(
    pass: &Candidate,
    failed: &Candidate,
    crates: &BTreeSet<String>,
    pass_crates: &HashMap<String, BTreeSet<String>>,
) -> bool {
    pass_crates
        .get(&pass.id)
        .is_some_and(|built| crates.is_subset(built))
        && matches!((&pass.evidence, &failed.evidence),
            (Some(super::StoredCompileEvidence::Passed { command: pass, .. }),
             Some(super::StoredCompileEvidence::Failed { command: failed, .. })) if pass == failed)
}

fn raw_failure_for_row(row: &Candidate) -> Option<CompileFailure> {
    match &row.evidence {
        Some(evidence) => evidence.failure(),
        None if row.output.chars().count() < crate::execution::checks::OUTPUT_TAIL_CHARS
            && !row.output.contains('…') =>
        {
            compile_failure(&row.output, |path| Some(path.to_string()))
        }
        None => None,
    }
}

pub(super) fn normalize_fingerprint(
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

pub(super) fn source_resolver<'a>(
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

/// Rustc normally prints paths relative to Cargo's workspace root. Some
/// invocations use repo-relative names; accept either only if it resolves
/// uniquely to a tracked file. Absolute paths require the measured workspace.
pub(super) fn normalize_source_path(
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

#[cfg(test)]
mod tests {
    use super::*;

    // Compiler blocks from observations 335020 and 335032 at 1ee53567.
    // The stored runner tails cannot attest that the full output survived;
    // the fixture models these blocks arriving complete at ingestion.
    const SOURCE_ERROR: &str = "\
error[E0308]: mismatched types
   --> os/cairn-core/src/pages/read.rs:284:83
    |
    = note: expected reference
note: function defined here
   --> os/cairn-core/src/mcp/api_client.rs:228:8
    |
";

    const MAIN_COMPILE_COMMAND: &str =
        "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core";

    /// A one-crate workspace whose `pages/read.rs` main recorded as broken.
    /// Returns the broken main commit.
    fn commit_broken_main(repo: &Path) -> String {
        cairn_core_base::jj::tests::init_project(repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        for (file, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'",
            ),
            ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
            (
                "src-tauri/os/cairn-core/src/pages/read.rs",
                "// broken source",
            ),
            (
                "src-tauri/os/cairn-core/src/mcp/api_client.rs",
                "// call target",
            ),
            ("src-tauri/Cargo.lock", "// original lock"),
        ] {
            let file = repo.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        }
        git(&["add", "-A"]);
        git(&["commit", "-m", "broken main"]);
        git(&["rev-parse", "HEAD"]).trim().to_string()
    }

    /// The stored evidence of main's `cairn-core (lib)` compile failure.
    fn main_compile_witness() -> String {
        let output = format!("{SOURCE_ERROR}error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error");
        let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
        serde_json::to_string(&super::super::StoredCompileEvidence::Failed {
            fingerprint: Some(failure.fingerprint),
            command: MAIN_COMPILE_COMMAND.into(),
            cargo_packages: BTreeSet::new(),
            targets: failure.targets,
            diagnostics: Vec::new(),
            diagnostics_omitted: 0,
        })
        .unwrap()
    }

    /// A lane certain to compile these libraries and nothing more.
    fn library_proof(platforms: &[&str], crates: &[&str]) -> LaneProof {
        LaneProof {
            platforms: platforms.iter().map(|p| p.to_string()).collect(),
            compile: RustCompileProof {
                crates: crates.iter().map(|c| c.to_string()).collect(),
                ..Default::default()
            },
        }
    }

    #[tokio::test]
    async fn the_sealed_review_tree_is_held_only_for_unmodified_main_compile_evidence() {
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        let path = |rel: &str| repo.join(rel);
        let note = "src-tauri/os/cairn-core/src/mcp/api_client.rs";
        let base = commit_broken_main(repo);
        let head_with = |branch: &str, file: &str| {
            git(&["checkout", "-b", branch, &base]);
            std::fs::write(path(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", branch]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let untouched = head_with("untouched", "unrelated.txt");
        let repaired = head_with("diagnostic-fix", note);
        let locked = head_with("lockfile-fix", "src-tauri/Cargo.lock");
        let crate_edit = head_with("other-crate-edit", "src-tauri/os/cairn-core/src/lib.rs");
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repo = cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
        let db = LocalDb::open_migrated_for_test(home.path().join("compile-evaluation.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
              VALUES('p','w','Project','cairn','/tmp/repo',1,1);",
        )
        .await
        .unwrap();
        let command = MAIN_COMPILE_COMMAND;
        let witness = main_compile_witness();
        let lane = |platforms: &[&str]| {
            HashMap::from([(
                "rust-tests".to_string(),
                library_proof(platforms, &["cairn-core"]),
            )])
        };
        let place = |head: &str, lanes: HashMap<String, LaneProof>| {
            let head = head.to_string();
            let (db, jj, repo, base) = (&db, &jj, &repo, base.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        jj,
                        repository: repo,
                        head: &head,
                        default_tip: base,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        let insert = |id: &'static str, name: &'static str, platform: &'static str| {
            let (db, base, witness) = (&db, base.as_str(), witness.as_str());
            async move {
                db.execute(
                    "INSERT INTO check_result_observations
                 (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                  environment_fingerprint, exit_code, verdict, complete, reusable,
                  parser_version, result_schema_version, ran_at, duration_ms, cadence,
                  output_tail, verdict_platform, compile_diagnostic_json)
                 VALUES(?1,'p',?2,'tree',?3,'input','env',101,'failed',1,1,1,1,1000,5,
                  'main','',?4,?5)",
                    cairn_db::turso::params![id, base, name, platform, witness],
                )
                .await
                .unwrap();
            }
        };
        insert("mac-fixture", "macos-compile", "macos").await;
        let with_no_incident = &place(&untouched, lane(&["macos"])).await["rust-tests"];
        assert_eq!(with_no_incident.observed_commit, base);
        assert!(with_no_incident.repair.is_none());
        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
             VALUES('repair','p',19,'Repair main','active','active','none',1,1);
             INSERT INTO main_incident_evidence(
                 project_id,fingerprint,event_key,draft_json,body,observation_id,
                 author_principal_json,appearance_snapshot_json,created_at,issue_id,
                 issue_uri,generation,comment_id,filed_at)
             VALUES('p','e0308','observation:mac-fixture','{}','compile break','mac-fixture',
                 '{}','{}',1,'repair','cairn://p/cairn/19',1,'comment',1);",
        ).await.unwrap();
        let cited = &place(&untouched, lane(&["macos"])).await["rust-tests"];
        assert!(cited.line().contains(&cited.observation));
        assert!(cited.line().contains("cairn://p/cairn/19"));
        db.execute(
            "UPDATE issues SET status='closed',closed_at=2 WHERE id='repair'",
            (),
        )
        .await
        .unwrap();
        assert!(place(&untouched, lane(&["macos"])).await["rust-tests"]
            .repair
            .is_none());
        assert!(place(&untouched, lane(&["macos", "linux"]))
            .await
            .is_empty());
        insert("linux-fixture", "external-host", "linux").await;
        assert!(place(&untouched, lane(&["macos", "linux"]))
            .await
            .contains_key("rust-tests"));
        assert!(place(&repaired, lane(&["macos", "linux"])).await.is_empty());
        assert!(place(&locked, lane(&["macos", "linux"])).await.is_empty());

        // A crate edit forces admission to run, but the exact main compiler
        // failure still belongs to the base. A different signature is red.
        assert!(place(&crate_edit, lane(&["linux"])).await.is_empty());
        let admitted = &place(&untouched, lane(&["linux"])).await["rust-tests"];
        let attribute = |fingerprint: CompileFingerprint| {
            let (db, jj, repo, head, base) = (&db, &jj, &repo, &crate_edit, &base);
            let lanes = lane(&["linux"]);
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        jj,
                        repository: repo,
                        head,
                        default_tip: base,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::ObservedResult(&fingerprint),
                )
                .await
                .unwrap()
            }
        };
        let matching = attribute(admitted.fingerprint.clone()).await;
        assert_eq!(matching["rust-tests"].line(), admitted.line());
        let mut different = admitted.fingerprint.clone();
        let mut diagnostic = different.diagnostics.pop_first().unwrap();
        diagnostic.code = "E0277".into();
        different.diagnostics.insert(diagnostic);
        assert!(attribute(different).await.is_empty());

        // The observed break is still an ancestor when the repaired tree
        // becomes main. That history must not hold a review of the repair.
        let after_repair = evaluate(
            Evaluation {
                db: &db,
                project: "p",
                project_key: "cairn",
                jj: &jj,
                repository: &repo,
                head: &repaired,
                default_tip: &repaired,
                now_ms: 2_000,
            },
            &lane(&["macos", "linux"]),
            CompileMatch::Admission(None),
        )
        .await
        .unwrap();
        assert!(after_repair.is_empty());

        // Advance main past the broken commit without touching compiler inputs.
        // A pass on a third platform only overrides extrapolation on that platform.
        let evaluate_advanced = |platforms: &[&str]| {
            let lanes = lane(platforms);
            let (db, jj, repo, tip) = (&db, &jj, &repo, untouched.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        jj,
                        repository: repo,
                        head: tip,
                        default_tip: tip,
                        now_ms: 2_000,
                    },
                    &lanes,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        let insert_pass = |id: &'static str, command: &str, crates: BTreeSet<String>| {
            let (db, commit) = (&db, untouched.as_str());
            let evidence = serde_json::to_string(&super::super::StoredCompileEvidence::Passed {
                command: command.into(),
                compiled_crates: crates,
            })
            .unwrap();
            async move {
                db.execute(
                    "INSERT INTO check_result_observations
                     (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                      environment_fingerprint, exit_code, verdict, complete, reusable,
                      parser_version, result_schema_version, ran_at, duration_ms, cadence,
                      output_tail, verdict_platform, compile_diagnostic_json)
                     VALUES(?1,'p',?2,'new-tree','executor-windows-check',?1,'env',0,
                            'passed',1,1,1,1,1500,5,'main','','windows',?3)",
                    cairn_db::turso::params![id, commit, evidence],
                )
                .await
                .unwrap();
            }
        };
        insert_pass(
            "unrelated-pass",
            "cargo check -p unrelated",
            BTreeSet::from(["unrelated".into()]),
        )
        .await;
        assert!(evaluate_advanced(&["macos", "windows"])
            .await
            .contains_key("rust-tests"));
        insert_pass(
            "covering-pass",
            command,
            BTreeSet::from(["cairn-core".into()]),
        )
        .await;
        assert!(evaluate_advanced(&["macos", "windows"]).await.is_empty());
        assert!(evaluate_advanced(&["macos", "linux"])
            .await
            .contains_key("rust-tests"));
    }

    /// The final admission gate and the planning engine, on a real repository
    /// whose main recorded a `cairn-core` compile break the review head does
    /// not touch. The Rust lane is omitted before it registers anything with
    /// the fleet and before any observation or cache write; the wave's other
    /// lanes, and a non-review consumer of the same lane, still run.
    #[tokio::test]
    async fn a_held_review_lane_never_reaches_the_fleet_and_its_siblings_still_run() {
        use crate::config::project_settings::CheckResourceClass;
        use crate::execution::cache::{InfraScopes, SealedCheckCoordinate};
        use crate::execution::checks::{
            head_infra_scopes, run_planned_checks_with_board,
            submit_turn_end_check_with_compile_gate, CheckAdoptionRecordingPlan, CheckConsumer,
            CheckExecMode, CheckFailureKind, CheckProducer, CheckRunCommit, PlannedCheckBatchItem,
            PlannedCheckRequest,
        };
        use crate::execution::selection::{CheckPlan, CheckScope};
        use cairn_config::project_source::ConfigRevision;
        use cairn_core_base::storage::RowExt;
        use std::sync::{Arc, Mutex};

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        git(&["checkout", "-b", "review", &base]);
        std::fs::write(project.path().join("unrelated.txt"), "// edit").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "review"]);
        let head = git(&["rev-parse", "HEAD"]).trim().to_string();
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();

        // The local executor is the only machine, so the host OS is the one
        // placeable platform and main's break was observed on it.
        let host = std::env::consts::OS;
        let elsewhere = if host == "windows" {
            "linux"
        } else {
            "windows"
        };
        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("held-lane.db"))
                .await
                .unwrap(),
        );
        let seed = format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','/tmp/repo','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1),('a2','j','running',1,1),('a3','j','running',1,1);"
        );
        db.execute_script(&seed).await.unwrap();
        db.execute(
            "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                host,
                main_compile_witness()
            ],
        )
        .await
        .unwrap();
        let observations = |check: &'static str| {
            let (db, head) = (&db, head.as_str());
            async move {
                db.query_one(
                    "SELECT COUNT(*) FROM check_result_observations
                     WHERE check_name=?1 AND commit_sha=?2",
                    cairn_db::turso::params![check, head],
                    |row| row.i64(0),
                )
                .await
                .unwrap()
            }
        };

        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let proof = |krate: &str| library_proof(&[host], &[krate]);
        let gate = super::super::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([
                ("rust-tests".to_string(), proof("cairn-core")),
                ("rust-api".to_string(), proof("cairn-api")),
            ]),
        };
        // The wave's early partition: only the lane whose crates the break
        // covers is held; a Rust lane on other crates stays runnable.
        assert_eq!(
            gate.refresh().await.into_keys().collect::<Vec<_>>(),
            ["rust-tests"]
        );

        let revision = ConfigRevision::InTreeCommit(head.clone());
        let plan = |name: &str, platform: &str| CheckPlan {
            workspace_inputs_reusable: true,
            name: name.into(),
            applies: true,
            command: format!("run {name}"),
            scope: CheckScope::Full,
            resource_class: CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            verdict_platforms: vec![platform.into()],
            reuse_refusal: None,
            verdict_runtime: Vec::new(),
            verdict_executor_ids: None,
            config_error: None,
            memory_class: Default::default(),
        };
        let producer = CheckProducer::new(CheckConsumer::TurnEnd, "a1");
        let request = |name: &str, platform: &str| {
            let plan = plan(name, platform);
            let input_hash = format!("input-{name}");
            let coordinate =
                SealedCheckCoordinate::new(&head, revision.clone(), "tree", &input_hash);
            PlannedCheckRequest {
                producer: producer.clone(),
                project_id: "p".into(),
                repository: project.path().to_string_lossy().into_owned(),
                store_dir: home.path().join("store"),
                sealed_commit: head.clone(),
                requesting_job_id: "j".into(),
                owner: cairn_common::executor_protocol::CellOwnerRef {
                    project_id: "p".into(),
                    project_key: Some("cairn".into()),
                    issue_number: None,
                    job_id: Some("j".into()),
                    execution_seq: None,
                    node_kind: None,
                },
                priority: crate::fleet::CellPriority::ReviewCheck,
                env: Vec::new(),
                item: PlannedCheckBatchItem {
                    recording_plan: Some(CheckAdoptionRecordingPlan::new(
                        &plan,
                        &coordinate,
                        "j",
                        "turn-checks:j",
                        &[],
                        &producer,
                    )),
                    sealed_workspace_check: None,
                    index: 0,
                    name: plan.name.clone(),
                    input_hash,
                    resource_identity:
                        crate::execution::wire::CheckResourceIdentityInput::Checkpoint {
                            name: plan.name.clone(),
                            command: plan.command.clone(),
                        },
                    command: plan.command.clone(),
                    stream_id: format!("stream-{name}"),
                    env: Vec::new(),
                    verdict_environment_names: Vec::new(),
                    timeout_ms: 0,
                    executor: None,
                    verdict_platforms: plan.verdict_platforms.clone(),
                    resource_class: plan.resource_class,
                    infra_scopes: InfraScopes::head_only("j", &head),
                    avoid_executor_ids: Vec::new(),
                },
                run_context: None,
                status_board: None,
                on_complete: None,
                seat: crate::fleet::seat::CheckSeat::Ordinary,
                publication: None,
            }
        };
        let bounded = std::time::Duration::from_secs(30);

        // The held lane answers from the gate. Reaching the fleet would have
        // tried to place it on the local executor instead of returning.
        let held = tokio::time::timeout(
            bounded,
            submit_turn_end_check_with_compile_gate(&orch, request("rust-tests", host), &gate),
        )
        .await
        .expect("a held lane returns without waiting on the fleet")
        .unwrap()
        .expect("main's compile break holds the Rust lane");
        assert_eq!(held.failure_kind, Some(CheckFailureKind::BaseCompileHeld));
        assert!(!held.cached && !held.passed);
        assert!(held.output_tail.contains("Held: main does not compile"));
        let holds = super::super::store::held_for_head(&db, "j", &head)
            .await
            .unwrap();
        let [record] = holds.as_slice() else {
            panic!("exactly the Rust lane is held: {holds:?}");
        };
        assert_eq!(
            (
                record.key.attempt_id.as_str(),
                record.key.check_name.as_str()
            ),
            ("a1", "rust-tests")
        );
        assert_eq!(
            record.evidence.origin,
            super::super::store::HoldOrigin::Admission
        );
        assert_eq!(record.evidence.observation_id, "main-break");
        assert_eq!(record.evidence.merge_base, base);
        assert_eq!(
            super::super::hold_line(record).as_deref(),
            Some(held.output_tail.as_str())
        );
        assert_eq!(observations("rust-tests").await, 0);

        // A sibling with no compile proof goes on to the fleet. Pinned to a
        // platform no machine serves, the fleet refuses it outright, so the
        // gate hands back no hold and records none.
        let sibling = tokio::time::timeout(
            bounded,
            submit_turn_end_check_with_compile_gate(
                &orch,
                request("frontend-tests", elsewhere),
                &gate,
            ),
        )
        .await
        .expect("an unplaceable sibling is refused, not queued")
        .unwrap();
        assert!(sibling.is_none(), "the sibling was submitted, not held");
        assert_eq!(
            super::super::store::held_for_head(&db, "j", &head)
                .await
                .unwrap()
                .len(),
            1
        );

        // The planning engine of the same attempt omits the confirmed hold
        // before executing anything, and runs the sibling.
        let plans = vec![
            (plan("rust-tests", host), "input-rust-tests".to_string()),
            (
                plan("frontend-tests", host),
                "input-frontend-tests".to_string(),
            ),
        ];
        let run = |consumer: CheckConsumer, commit: String, attempt: &'static str| {
            let executed = Arc::new(Mutex::new(Vec::<String>::new()));
            let (db, plans) = (&db, &plans);
            async move {
                let revision = ConfigRevision::InTreeCommit(commit.clone());
                let coordinates = plans
                    .iter()
                    .map(|(_, input)| {
                        SealedCheckCoordinate::new(&commit, revision.clone(), "tree", input)
                    })
                    .collect::<Vec<_>>();
                let record = executed.clone();
                let outcomes = run_planned_checks_with_board(
                    db.clone(),
                    "p",
                    CheckRunCommit {
                        evaluated: &commit,
                        governing_revision: &revision,
                    },
                    "tree",
                    "j",
                    plans,
                    &coordinates,
                    &head_infra_scopes(plans.len(), "j", &commit),
                    "turn-checks:j",
                    &CheckProducer::new(consumer, attempt),
                    CheckExecMode::Isolated,
                    None,
                    None,
                    &[],
                    consumer != CheckConsumer::TurnEnd,
                    move |index, _command, _stream| {
                        record.lock().unwrap().push(plans[index].0.name.clone());
                        async {
                            Ok::<_, String>(crate::runs::batches::checks::CheckExecResult {
                                exit_code: Some(0),
                                output: "ok".into(),
                                timed_out: false,
                                duration_ms: Some(1),
                                provenance: None,
                                publication: None,
                            })
                        }
                    },
                    |_| {},
                )
                .await;
                let executed = executed.lock().unwrap().clone();
                (outcomes, executed)
            }
        };
        let (outcomes, executed) = run(CheckConsumer::TurnEnd, head.clone(), "a1").await;
        assert_eq!(executed, ["frontend-tests"]);
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld)
        );
        assert_eq!(outcomes[0].output_tail, held.output_tail);
        assert!(!outcomes[0].cached);
        assert!(outcomes[1].passed);
        assert_eq!(observations("rust-tests").await, 0);
        assert_eq!(observations("frontend-tests").await, 1);

        // An explicit request on the held head is not a review lane: it runs.
        let (outcomes, executed) = run(CheckConsumer::Requested, head.clone(), "a1").await;
        assert!(executed.contains(&"rust-tests".to_string()), "{executed:?}");
        assert!(outcomes[0].passed);
        assert_eq!(observations("rust-tests").await, 1);

        // Even on the exact broken commit, neither main cadence nor a manual
        // request may inherit a review hold for the same job, attempt and lane.
        let base_gate = super::super::ReviewCompileGate {
            head: base.clone(),
            ..gate
        };
        let reason = base_gate.for_lane("rust-tests").await.unwrap();
        for (consumer, attempt) in [
            (CheckConsumer::MainCadence, "a2"),
            (CheckConsumer::Requested, "a3"),
        ] {
            assert!(base_gate
                .settle(
                    "j",
                    attempt,
                    "rust-tests",
                    "input-rust-tests",
                    reason.clone(),
                    super::super::store::HoldOrigin::Admission,
                )
                .await
                .unwrap());
            let (outcomes, executed) = run(consumer, base.clone(), attempt).await;
            assert!(executed.iter().any(|name| name == "rust-tests"));
            assert!(outcomes[0].passed && !outcomes[0].cached, "{consumer:?}");
        }
    }

    /// One physical run of a review lane, shared by the turn-end wave and an
    /// explicit request that coalesced onto it, fails with main's compile
    /// break. The review subscriber attributes the red to main and holds; the
    /// requester asked for the verdict and records and receives the red. The
    /// requester's recording is that same run, so it must not retire the
    /// review's hold, which the turn-end subscriber settled first.
    #[tokio::test]
    async fn a_coalesced_explicit_request_gets_the_red_while_review_keeps_the_hold() {
        use crate::config::project_settings::CheckResourceClass;
        use crate::execution::cache::SealedCheckCoordinate;
        use crate::execution::checks::{
            head_infra_scopes, run_planned_checks_with_board, CheckConsumer, CheckExecMode,
            CheckFailureKind, CheckProducer, CheckRunCommit,
        };
        use crate::execution::selection::{CheckPlan, CheckScope};
        use cairn_config::project_source::ConfigRevision;
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        git(&["checkout", "-b", "review", &base]);
        std::fs::write(project.path().join("unrelated.txt"), "// edit").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "review"]);
        let head = git(&["rev-parse", "HEAD"]).trim().to_string();
        let host = std::env::consts::OS;

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("shared-run.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','review',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                host,
                main_compile_witness()
            ],
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(bin)
        .build();

        let plans = vec![(
            CheckPlan {
                workspace_inputs_reusable: true,
                name: "rust-tests".into(),
                applies: true,
                command: "run rust-tests".into(),
                scope: CheckScope::Full,
                resource_class: CheckResourceClass::Shared,
                verdict_environment_names: Vec::new(),
                verdict_platforms: vec![host.into()],
                reuse_refusal: None,
                verdict_runtime: Vec::new(),
                verdict_executor_ids: None,
                config_error: None,
                memory_class: Default::default(),
            },
            "input-rust-tests".to_string(),
        )];
        let revision = ConfigRevision::InTreeCommit(head.clone());
        let coordinates = [SealedCheckCoordinate::new(
            &head,
            revision.clone(),
            "tree",
            "input-rust-tests",
        )];
        let scopes = head_infra_scopes(1, "j", &head);
        // Every subscriber of the one execution is handed the same publication.
        let shared = crate::fleet::PublicationCoordination::for_request((
            "shared-request".into(),
            "shared-attempt".into(),
        ));
        let output = format!(
            "{SOURCE_ERROR}error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error"
        );
        let subscribe = |consumer: CheckConsumer| {
            let (db, orch, plans, shared, output) = (&db, &orch, &plans, &shared, &output);
            let (revision, coordinates, scopes, head) = (&revision, &coordinates, &scopes, &head);
            async move {
                run_planned_checks_with_board(
                    db.clone(),
                    "p",
                    CheckRunCommit {
                        evaluated: head,
                        governing_revision: revision,
                    },
                    "tree",
                    "j",
                    plans,
                    coordinates,
                    scopes,
                    "turn-checks:j",
                    &CheckProducer::new(consumer, "a1"),
                    CheckExecMode::Shared,
                    Some(orch),
                    None,
                    &[],
                    consumer != CheckConsumer::TurnEnd,
                    move |_, _, _| async move {
                        Ok::<_, String>(crate::runs::batches::checks::CheckExecResult {
                            exit_code: Some(101),
                            output: output.clone(),
                            timed_out: false,
                            duration_ms: Some(1),
                            provenance: Some(cairn_common::executor_protocol::CellExecutionMeta {
                                executor_protocol_version: None,
                                commands_exited_at_unix_ms: None,
                                warmth: None,
                                load_context: None,
                                executor_id: "local".into(),
                                executor_device_id: "device".into(),
                                executor_connection_generation: 1,
                                cell_id: "slot-1".into(),
                                cell_epoch: 1,
                                started_at_unix_ms: 1,
                                finished_at_unix_ms: 2,
                                duration_ms: Some(1),
                                peak_rss_bytes: None,
                                peak_physical_footprint_bytes: None,
                                peak_process: None,
                                cpu: None,
                                allocation: None,
                                disk_delta_bytes: None,
                                measurement_quality: None,
                                environment_fingerprint: "env".into(),
                                verdict_platform: Some(host.into()),
                                verdict_arch: Some(std::env::consts::ARCH.into()),
                                verdict_environment_hash: None,
                                sandbox: None,
                                toolchain_fingerprint: None,
                                containment: None,
                                stop: None,
                                cell_origin: None,
                                test_phase: None,
                                build_job_processes: None,
                            }),
                            publication: Some(shared.clone()),
                        })
                    },
                    |_| {},
                )
                .await
                .remove(0)
            }
        };

        // The review subscriber settles its hold before the requester records:
        // the order in which a timestamp comparison alone retired the hold.
        let review = subscribe(CheckConsumer::TurnEnd).await;
        assert_eq!(review.failure_kind, Some(CheckFailureKind::BaseCompileHeld));
        assert!(
            review.output_tail.contains("cairn-core"),
            "{}",
            review.output_tail
        );
        assert!(review.recorded.is_none(), "a hold writes no observation");

        let requested = subscribe(CheckConsumer::Requested).await;
        assert!(!requested.passed);
        assert_eq!(requested.exit_code, Some(101));
        assert_eq!(
            requested.failure_kind, None,
            "the requester gets the red itself, never a base hold"
        );
        let recorded = requested
            .recorded
            .as_ref()
            .expect("the requester's red is recorded");
        let (verdict, publication) = db
            .query_one(
                "SELECT verdict, publication_id FROM check_result_observations WHERE id=?1",
                cairn_db::turso::params![recorded.id.as_str()],
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert_eq!(verdict, "failed");
        assert_eq!(publication.as_deref(), Some(shared.id()));

        let holds = super::super::store::held_for_head(&db, "j", &head)
            .await
            .unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the review keeps its held attribution: {holds:?}");
        };
        assert_eq!(hold.key.check_name, "rust-tests");
        assert_eq!(
            hold.evidence.origin,
            super::super::store::HoldOrigin::Result {
                publication: Some(shared.id().to_string())
            }
        );
        assert_eq!(hold.evidence.observation_id, "main-break");
    }

    /// A review branch held by main's compile break stays on the broken tree
    /// while main is repaired underneath it. The merge-base does not change, so
    /// the recheck sees identical hold coordinates and only the default tip can
    /// show the break no longer applies. It must still persist a successor that
    /// carries the unmoved head; a wave in flight leaves that demand unclaimed.
    #[tokio::test]
    async fn a_repair_on_main_rearms_a_held_branch_that_did_not_move() {
        use super::super::store;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        let commit_on_base = |branch: &str, file: &str| {
            git(&["checkout", "-b", branch, &base]);
            std::fs::write(project.path().join(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", branch]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let head = commit_on_base("review", "unrelated.txt");
        let repair = commit_on_base("repair", "src-tauri/os/cairn-core/src/pages/read.rs");
        let host = std::env::consts::OS;

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("idle-rearm.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{base}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{head}',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        db.execute(
            "INSERT INTO check_result_observations
             (id, project_id, commit_sha, tree_hash, check_name, input_hash,
              environment_fingerprint, exit_code, verdict, complete, reusable,
              parser_version, result_schema_version, ran_at, duration_ms, cadence,
              output_tail, verdict_platform, compile_diagnostic_json)
             VALUES('main-break','p',?1,'tree','macos-compile','input','env',101,'failed',1,1,1,1,
              ?2,5,'main','',?3,?4)",
            cairn_db::turso::params![
                base.as_str(),
                chrono::Utc::now().timestamp_millis(),
                host,
                main_compile_witness()
            ],
        )
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(bin.clone())
        .build();

        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let gate = super::super::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([(
                "rust-tests".to_string(),
                library_proof(&[host], &["cairn-core"]),
            )]),
        };
        let reason = gate
            .for_lane("rust-tests")
            .await
            .expect("main's break holds the lane");
        assert_eq!(reason.merge_base, base);
        assert!(gate
            .settle(
                "j",
                "a1",
                "rust-tests",
                "input-rust-tests",
                reason,
                store::HoldOrigin::Admission,
            )
            .await
            .unwrap());
        let holds = store::held_for_head(&db, "j", &head).await.unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the admission hold is recorded: {holds:?}");
        };
        // A wave in flight keeps the arm from spawning, leaving the persisted
        // demand to inspect.
        let slot = orch.try_begin_turn_end_checks("j", "a1").ok().unwrap();

        let _ = super::super::recheck_compile_holds(&orch, Some("p"), None).await;
        assert!(store::pending_rearms(&db, Some("p"))
            .await
            .unwrap()
            .is_empty());
        assert_eq!(
            store::held_for_head(&db, "j", &head).await.unwrap().len(),
            1,
            "main still at the break keeps the hold"
        );

        // Main moves onto the repair; the branch does not.
        db.execute(
            "UPDATE projects SET default_branch=?1 WHERE id='p'",
            (repair.as_str(),),
        )
        .await
        .unwrap();
        let _ = super::super::recheck_compile_holds(&orch, Some("p"), None).await;
        let demands = store::pending_rearms(&db, Some("p")).await.unwrap();
        let [demand] = demands.as_slice() else {
            panic!("one successor is owed: {demands:?}");
        };
        assert_eq!(demand.job_id, "j");
        assert_eq!(
            (
                demand.successor.commit.as_str(),
                demand.successor.merge_base.as_str()
            ),
            (head.as_str(), base.as_str()),
            "the successor carries the unmoved branch and gates its own tree"
        );
        assert_eq!(demand.lanes, std::slice::from_ref(&hold.key));
        assert!(store::held_for_head(&db, "j", &head)
            .await
            .unwrap()
            .is_empty());
        assert!(orch.turn_end_checks_in_flight("j"));
        assert!(db
            .query_opt_text(
                "SELECT state FROM turn_end_check_attempts WHERE id=?1",
                (demand.successor.attempt_id.clone(),),
            )
            .await
            .unwrap()
            .is_none());

        // Another evidence edge reuses the persisted successor.
        let _ = super::super::recheck_compile_holds(&orch, Some("p"), None).await;
        assert_eq!(
            store::pending_rearms(&db, Some("p")).await.unwrap(),
            demands
        );
        drop(slot);
    }

    // Observation 380168: main's rust-lint at 2d6ab34 on 12-12. The stored tail
    // elides the head of stderr, which is only `Checking` progress; the rest
    // is verbatim, bun's double-quoted wrapper line included.
    const RUST_LINT_380168: &str = "\
Built page render bundle (eadc1baeeac2) → /home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/runtime/page-render
rebuild actor is current

❌ clippy: the compile failed; showing compiler diagnostics (1 reported).
error[E0425]: cannot find function `read_issue` in module `super::super::issue`
    --> os/cairn-resources/src/node.rs:6269:34
     |
6269 |             super::super::issue::read_issue(
     |                                  ^^^^^^^^^^ not found in `super::super::issue`


stderr:
    Checking cairn-core v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/os/cairn-core)
    Checking cairn-resources v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-7/src-tauri/os/cairn-resources)
error: could not compile `cairn-resources` (lib test) due to 1 previous error
warning: build failed, waiting for other jobs to finish...
error: script \"check:rust\" exited with code 1
";

    /// The result file `scripts/check-rust.ts` hands back for 380168: the
    /// compiler error is the lint result's one failure, and rustc's structured
    /// form of it rides beside.
    const RUST_LINT_380168_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[{"name":"src-tauri/os/cairn-resources/src/node.rs:6269 E0425","message":"cannot find function `read_issue` in module `super::super::issue`"}],"compileDiagnostics":[{"code":"E0425","message":"cannot find function `read_issue` in module `super::super::issue`","package":"cairn-resources","primary":{"file":"src-tauri/os/cairn-resources/src/node.rs","line":6269,"label":"not found in `super::super::issue`"},"secondary":[]}]}"#;

    /// The result file `scripts/test-rust-nextest.ts` hands back for 380956's
    /// compile-blocked run, with rustc's structured form of its error.
    const RUST_TESTS_380956_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"nextest","complete":false,"selection":"full","tests":[],"undeclaredSkips":0,"report":"nextest enumeration: 0 passed, 0 failed, 0 skipped, 0 deferred; 0 filtered skips\nnextest Summary unavailable","accounting":{"version":1,"inventory":{"state":"unavailable","reason":"nextest enumerates its test binaries when it runs; the runner takes no list before the run"},"passes":[{"pass":"full","processes":1,"started":0,"enumerated":{"passed":0,"failed":0,"skipped":0,"deferred":0},"unresolved":0,"unresolvedIds":[],"runner":null,"runnerReconciled":null,"filteredSkips":0,"skipWitnesses":0,"terminalWithoutStart":0,"retried":0,"collectionFailures":0,"stderrOnlyFailures":0}],"transfers":{"selfSkips":0,"ledgerOnlySkips":0,"tierOverlap":0,"rerunSuperseded":0,"rerunDeclined":0},"final":{"passed":0,"failed":0,"skipped":0,"deferred":0,"rows":0,"duplicateIds":0},"blockedBy":"compile"},"compileDiagnostics":[{"code":"E0061","message":"this function takes 4 arguments but 3 arguments were supplied","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":638,"label":null},"secondary":[{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":642,"label":"argument #4 of type `BodyFormat` is missing"},{"file":"src-tauri/os/cairn-common/src/read.rs","line":617,"label":"associated function defined here"}]}]}"#;

    /// A main rust-lint report of a cascade larger than it shows (as
    /// `scripts/lib/rust-compile-report.ts` caps it), with the result file's
    /// structured list of every error. The text proves no complete failure.
    const RUST_LINT_CASCADE: &str = "\
❌ clippy: the compile failed; showing compiler diagnostics (12 reported).
error[E0061]: this function takes 4 arguments but 3 arguments were supplied
   --> os/cairn-core/src/search/web.rs:638:31
… 11 more compiler diagnostic(s) not shown

stderr:
error: could not compile `cairn-core` (lib test) due to 12 previous errors
error: script \"check:rust\" exited with code 1
";
    const RUST_LINT_CASCADE_RESULT: &str = r#"CAIRN_CHECK_RESULT_JSON={"schemaVersion":1,"parser":"rust-lint","complete":true,"selection":"unknown","tests":[],"undeclaredSkips":0,"failures":[{"name":"src-tauri/os/cairn-core/src/search/web.rs:638 E0061","message":"this function takes 4 arguments but 3 arguments were supplied"}],"compileDiagnostics":[{"code":"E0061","message":"this function takes 4 arguments but 3 arguments were supplied","package":"cairn-core","primary":{"file":"src-tauri/os/cairn-core/src/search/web.rs","line":638,"label":null},"secondary":[{"file":"src-tauri/os/cairn-common/src/read.rs","line":617,"label":"associated function defined here"}]}]}"#;

    // Observation 380956: main's rust-tests full run at 45c57bf on 12-12, the
    // `cargo test --no-run` compile. As above, only the elided `Compiling`
    // head of stderr is dropped.
    const RUST_TESTS_380956: &str = "\
ℹ️  preparing the app crate's prerequisites: the run selects the whole workspace.
Built page render bundle (190e894552ec) → /home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/runtime/page-render
rebuild actor is current
ℹ️  plan audit: not evaluated (no test ran).


stderr:
   Compiling cairn-common v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/os/cairn-common)
   Compiling cairn-core v0.14.0 (/home/dev/.cairn-exec/build-slots/cairn/slot-1/src-tauri/os/cairn-core)
error[E0061]: this function takes 4 arguments but 3 arguments were supplied
   --> os/cairn-core/src/search/web.rs:638:31
    |
638 |                           meta: SegmentMeta::new(
    |  _______________________________^^^^^^^^^^^^^^^^-
639 | |                             \"https://example.test/5\",
640 | |                             SegmentKind::Resource,
641 | |                             NaturalUnit::Line,
642 | |                         ),
    | |_________________________- argument #4 of type `BodyFormat` is missing
    |
note: associated function defined here
   --> os/cairn-common/src/read.rs:617:12
    |
617 |     pub fn new(
    |            ^^^
help: provide the argument
    |
638 |                         meta: SegmentMeta::new(
...
641 |                             NaturalUnit::Line,
642 ~                             /* BodyFormat */,
643 ~                         ),
    |

For more information about this error, try `rustc --explain E0061`.
error: could not compile `cairn-core` (lib test) due to 1 previous error
warning: build failed, waiting for other jobs to finish...
error: command `/home/dev/.rustup/toolchains/1.99.1-x86_64-unknown-linux-gnu/bin/cargo test --no-run --message-format json-render-diagnostics --workspace --features test-utils` exited with code 101
error: script \"test:rust:full\" exited with code 101
";

    #[test]
    fn the_12_13_main_breaks_parse_as_library_test_failures() {
        use crate::execution::checks::CompileTarget;
        for (output, krate, code) in [
            (RUST_LINT_380168, "cairn-resources", "E0425"),
            (RUST_TESTS_380956, "cairn-core", "E0061"),
        ] {
            let failure = compile_failure(output, |path| Some(path.into()))
                .unwrap_or_else(|| panic!("{krate} parses"));
            assert_eq!(
                failure.targets,
                CompileTargets::from([(krate.into(), [CompileTarget::LibTest].into())])
            );
            let codes = failure
                .fingerprint
                .diagnostics
                .iter()
                .map(|d| d.code.as_str())
                .collect::<Vec<_>>();
            assert_eq!(codes, [code]);
        }
    }

    /// What the executor reported for one run, on the platform it names.
    fn provenance(platform: &str) -> cairn_common::executor_protocol::CellExecutionMeta {
        cairn_common::executor_protocol::CellExecutionMeta {
            executor_protocol_version: None,
            commands_exited_at_unix_ms: None,
            warmth: None,
            load_context: None,
            executor_id: "fleet".into(),
            executor_device_id: "device".into(),
            executor_connection_generation: 1,
            cell_id: "slot-1".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(1),
            peak_rss_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: "env".into(),
            verdict_platform: Some(platform.into()),
            verdict_arch: Some("x86_64".into()),
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            test_phase: None,
            build_job_processes: None,
        }
    }

    fn lane_plan(
        name: &str,
        command: &str,
        platform: &str,
    ) -> crate::execution::selection::CheckPlan {
        crate::execution::selection::CheckPlan {
            workspace_inputs_reusable: true,
            name: name.into(),
            applies: true,
            command: command.into(),
            scope: crate::execution::selection::CheckScope::Full,
            resource_class: crate::config::project_settings::CheckResourceClass::Shared,
            verdict_environment_names: Vec::new(),
            verdict_platforms: vec![platform.into()],
            verdict_runtime: Vec::new(),
            reuse_refusal: None,
            verdict_executor_ids: None,
            config_error: None,
            memory_class: Default::default(),
        }
    }

    /// One lane to run: its plan, input hash, and the exit and output its
    /// fake executor reports.
    struct FakeLane {
        plan: crate::execution::selection::CheckPlan,
        input: String,
        exit: i32,
        output: String,
    }

    /// Run lanes through the production planning engine. Returns each lane's
    /// outcome and the names the executor was handed, in order.
    async fn run_lanes(
        db: &std::sync::Arc<LocalDb>,
        orch: Option<&crate::orchestrator::Orchestrator>,
        consumer: crate::execution::checks::CheckConsumer,
        commit: &str,
        attempt: &str,
        lanes: &[FakeLane],
        platform: &str,
    ) -> (Vec<crate::execution::checks::CheckOutcome>, Vec<String>) {
        use crate::execution::cache::SealedCheckCoordinate;
        use crate::execution::checks::{
            head_infra_scopes, run_planned_checks_with_board, CheckConsumer, CheckExecMode,
            CheckProducer, CheckRunCommit,
        };
        use cairn_config::project_source::ConfigRevision;
        use std::sync::{Arc, Mutex};

        let revision = ConfigRevision::InTreeCommit(commit.to_string());
        let plans = lanes
            .iter()
            .map(|lane| (lane.plan.clone(), lane.input.clone()))
            .collect::<Vec<_>>();
        let coordinates = plans
            .iter()
            .map(|(_, input)| SealedCheckCoordinate::new(commit, revision.clone(), "tree", input))
            .collect::<Vec<_>>();
        let results = lanes
            .iter()
            .map(|lane| (lane.plan.name.clone(), lane.exit, lane.output.clone()))
            .collect::<Vec<_>>();
        let executed = Arc::new(Mutex::new(Vec::<String>::new()));
        let record = executed.clone();
        let platform = platform.to_string();
        let outcomes = run_planned_checks_with_board(
            db.clone(),
            "p",
            CheckRunCommit {
                evaluated: commit,
                governing_revision: &revision,
            },
            "tree",
            "j",
            &plans,
            &coordinates,
            &head_infra_scopes(plans.len(), "j", commit),
            "turn-checks:j",
            &CheckProducer::new(consumer, attempt),
            CheckExecMode::Isolated,
            orch,
            None,
            &[],
            consumer != CheckConsumer::TurnEnd,
            move |index, _command, _stream| {
                let (name, exit, output) = results[index].clone();
                record.lock().unwrap().push(name);
                let provenance = provenance(&platform);
                async move {
                    Ok::<_, String>(crate::runs::batches::checks::CheckExecResult {
                        exit_code: Some(exit),
                        output,
                        timed_out: false,
                        duration_ms: Some(1),
                        provenance: Some(provenance),
                        publication: None,
                    })
                }
            },
            |_| {},
        )
        .await;
        let executed = executed.lock().unwrap().clone();
        (outcomes, executed)
    }

    /// The 12-13 breaks, end to end. Main's rust-tests and rust-lint rows are
    /// recorded by the production recorder from the real outputs; the review
    /// rust-lint lane gets its proof from the real `bun run check:rust` check
    /// and is held at admission only by main's own rust-lint recording; a
    /// review rust-tests red on main's signature is attributed to main. Every
    /// edit that could be the repair, or that changes what the break depends
    /// on, runs.
    ///
    /// Main: c1 breaks `cairn-core (lib test)` (E0061, whose note names
    /// `cairn-common`); c2 repairs it and breaks `cairn-resources (lib test)`
    /// (E0425); c3 advances without touching compiler inputs.
    #[tokio::test]
    async fn main_lib_test_breaks_hold_review_rust_lint_and_attribute_rust_tests() {
        use crate::execution::checks::{
            CheckConsumer, CheckFailureKind, CompileTarget, StoredCompileEvidence,
        };
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        cairn_core_base::jj::tests::init_project(repo);
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(repo, args);
        let write = |file: &str, content: &str| {
            let file = repo.join(file);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, content).unwrap();
        };
        let commit = |message: &str| {
            git(&["add", "-A"]);
            git(&["commit", "-m", message]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let common = "src-tauri/os/cairn-common/src/read.rs";
        let web = "src-tauri/os/cairn-core/src/search/web.rs";
        let node = "src-tauri/os/cairn-resources/src/node.rs";
        for (file, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-common','os/cairn-core','os/cairn-resources']",
            ),
            (
                "src-tauri/os/cairn-common/Cargo.toml",
                "[package]\nname='cairn-common'\nversion='0.1.0'",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'\n\
                 [dependencies]\ncairn-common={path='../cairn-common'}",
            ),
            (
                "src-tauri/os/cairn-resources/Cargo.toml",
                "[package]\nname='cairn-resources'\nversion='0.1.0'\n\
                 [dependencies]\ncairn-core={path='../cairn-core'}",
            ),
            ("src-tauri/os/cairn-common/src/lib.rs", "// crate"),
            ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
            ("src-tauri/os/cairn-resources/src/lib.rs", "// crate"),
            (common, "// callee"),
            (web, "// caller with three arguments"),
            (node, "// calls issue::read_issue"),
            ("src-tauri/Cargo.lock", "// lock"),
            (
                "scripts/check-rust.ts",
                "// clippy --workspace --all-targets",
            ),
        ] {
            write(file, content);
        }
        let c1 = commit("main breaks cairn-core's lib test");
        write(web, "// caller with four arguments");
        write(node, "// calls a removed issue::read_issue");
        let c2 = commit("main repairs cairn-core and breaks cairn-resources' lib test");
        write("advance.txt", "main moves on");
        let c3 = commit("main advances");
        let branch = |name: &str, from: &str, file: &str| {
            git(&["checkout", "-b", name, from]);
            write(file, "// branch edit");
            commit(name)
        };
        let core_untouched = branch("core-untouched", &c1, "unrelated.txt");
        let core_repair = branch("core-repair", &c1, common);
        let core_crate = branch("core-crate", &c1, "src-tauri/os/cairn-core/src/lib.rs");
        let lint_untouched = branch("lint-untouched", &c2, "unrelated.txt");
        let lint_file = branch("lint-file", &c2, node);
        let lint_crate = branch("lint-crate", &c2, "src-tauri/os/cairn-resources/src/lib.rs");
        let lint_lock = branch("lint-lock", &c2, "src-tauri/Cargo.lock");
        // Possible repairs no diagnostic names: a file in a crate the failing
        // crate depends on, directly and transitively.
        let lint_dependency = branch(
            "lint-dependency",
            &c2,
            "src-tauri/os/cairn-core/src/issue.rs",
        );
        let lint_transitive = branch(
            "lint-transitive",
            &c2,
            "src-tauri/os/cairn-common/src/lib.rs",
        );

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("lib-test-breaks.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{c3}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','review',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1),('a2','j','running',1,1);",
            repo = repo.to_string_lossy(),
        ))
        .await
        .unwrap();
        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(bin.clone())
        .build();
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), repo).unwrap();

        // The review rust-lint check exactly as this repository declares it.
        let checks = HashMap::from([(
            "rust-lint".to_string(),
            serde_json::from_value::<crate::config::project_settings::CheckCommand>(
                serde_json::json!({
                    "command": "bun run check:rust",
                    "when": "review",
                    "verdictPlatforms": ["linux"],
                }),
            )
            .unwrap(),
        )]);
        let gate_at = |head: &str, changed: &str| {
            let entries = jj::tree_entries(&jj, &repository, head).unwrap();
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            let tree = TreeSnapshot::new(Some(&entries), &blobs);
            let inputs = ResolvedInputs::resolve(&checks, &HashMap::new(), &tree);
            let changed = [cairn_core_base::jj::GraphFileChange {
                path: changed.into(),
                previous_path: None,
                status: "modified".into(),
                additions: 1,
                deletions: 0,
            }];
            let plans = crate::execution::selection::plan_checks(&checks, &inputs, &changed, "");
            let proofs =
                super::super::review_compile_proofs(&plans, &checks, &inputs, &changed, &tree);
            super::super::ReviewCompileGate {
                db: db.clone(),
                project: "p".into(),
                project_key: "cairn".into(),
                jj: jj.clone(),
                repository: repository.clone(),
                head: head.into(),
                proofs,
            }
        };
        let held_lanes = |head: String, changed: &'static str| {
            let gate = gate_at(&head, changed);
            async move { gate.refresh().await }
        };
        let stored = |check: &'static str, at: String| {
            let db = db.clone();
            async move {
                let (json, complete) = db
                    .query_one(
                        "SELECT compile_diagnostic_json, complete FROM check_result_observations
                         WHERE check_name=?1 AND commit_sha=?2 AND cadence='main'",
                        cairn_db::turso::params![check, at.as_str()],
                        |row| Ok((row.opt_text(0)?, row.i64(1)?)),
                    )
                    .await
                    .unwrap();
                let evidence: StoredCompileEvidence =
                    serde_json::from_str(&json.expect("main recorded the compile diagnostic"))
                        .unwrap();
                (evidence.failure().expect("a failed compile"), complete)
            }
        };
        let observations = |check: &'static str, at: String| {
            let db = db.clone();
            async move {
                db.query_one(
                    "SELECT COUNT(*) FROM check_result_observations
                     WHERE check_name=?1 AND commit_sha=?2",
                    cairn_db::turso::params![check, at.as_str()],
                    |row| row.i64(0),
                )
                .await
                .unwrap()
            }
        };

        // Main's rust-tests run at c1, through the production recorder.
        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-tests", "bun run test:rust:full", "linux"),
                input: "main-rust-tests".into(),
                exit: 101,
                output: format!("{RUST_TESTS_380956}{RUST_TESTS_380956_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let (core_break, complete) = stored("rust-tests", c1.clone()).await;
        assert_eq!(complete, 0, "a compile-blocked test run is incomplete");
        // The incomplete row carries its result's structured list beside the
        // signature every decision below reads.
        let recorded: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-tests' AND commit_sha=?1",
                (c1.clone(),),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            &recorded,
            StoredCompileEvidence::Failed { fingerprint: Some(_), diagnostics, .. }
                if diagnostics[0].secondary[1].file == "src-tauri/os/cairn-common/src/read.rs"
        ));
        assert_eq!(
            core_break.targets,
            CompileTargets::from([("cairn-core".into(), [CompileTarget::LibTest].into())])
        );
        let diagnostic = core_break.fingerprint.diagnostics.first().unwrap();
        assert_eq!(diagnostic.code, "E0061");
        assert!(
            diagnostic
                .sites
                .iter()
                .any(|(path, _, _)| path == "os/cairn-common/src/read.rs"),
            "the note's site in the callee's crate is kept: {:?}",
            diagnostic.sites
        );

        // Main's rust-lint at c1 reporting a cascade larger than its text
        // shows: the row carries rustc's structured list and no signature,
        // and it holds nothing.
        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint-c1-cascade".into(),
                exit: 1,
                output: format!("{RUST_LINT_CASCADE}{RUST_LINT_CASCADE_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let cascade: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-lint' AND commit_sha=?1",
                (c1.clone(),),
            )
            .await
            .unwrap()
            .expect("the structured list is recorded where the text proved nothing"),
        )
        .unwrap();
        assert!(!cascade.has_signature());
        assert!(matches!(
            &cascade,
            StoredCompileEvidence::Failed { diagnostics, .. }
                if diagnostics[0].secondary[0].file == "src-tauri/os/cairn-common/src/read.rs"
        ));

        // Another command's break does not hold rust-lint: which targets
        // clippy enables (a `required-features` test, say) is not modeled.
        assert!(held_lanes(core_untouched.clone(), "unrelated.txt")
            .await
            .is_empty());
        // Main's own rust-lint recording the same break holds it.
        let e0061 = &RUST_TESTS_380956[RUST_TESTS_380956.find("error[E0061]").unwrap()
            ..RUST_TESTS_380956.find("error: could not compile").unwrap()];
        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c1,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint-c1".into(),
                exit: 1,
                output: format!(
                    "{e0061}error: could not compile `cairn-core` (lib test) due to 1 previous error\n\
                     error: script \"check:rust\" exited with code 1\n"
                ),
            }],
            "linux",
        )
        .await;
        assert_eq!(
            held_lanes(core_untouched.clone(), "unrelated.txt")
                .await
                .into_keys()
                .collect::<Vec<_>>(),
            ["rust-lint"]
        );
        // A repair in the callee's crate, which only the note names, and an
        // edit to the failing crate both run.
        assert!(held_lanes(core_repair.clone(), common).await.is_empty());
        assert!(
            held_lanes(core_crate.clone(), "src-tauri/os/cairn-core/src/lib.rs")
                .await
                .is_empty()
        );

        // A review rust-tests red on main's exact signature is main's; a
        // different error is the branch's own.
        let review_rust_tests = |input: &str, output: String| FakeLane {
            plan: lane_plan("rust-tests", "bun run test:rust", "linux"),
            input: input.into(),
            exit: 101,
            output,
        };
        let (outcomes, _) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &core_untouched,
            "a1",
            &[review_rust_tests(
                "review-rust-tests-other",
                RUST_TESTS_380956.replace("E0061", "E0060"),
            )],
            "linux",
        )
        .await;
        assert_eq!(
            outcomes[0].failure_kind, None,
            "{}",
            outcomes[0].output_tail
        );
        assert!(!outcomes[0].passed);
        let (outcomes, _) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &core_untouched,
            "a1",
            &[review_rust_tests(
                "review-rust-tests",
                RUST_TESTS_380956.into(),
            )],
            "linux",
        )
        .await;
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld),
            "{}",
            outcomes[0].output_tail
        );
        assert!(outcomes[0].output_tail.contains("E0061"));
        let holds = super::super::store::held_for_head(&db, "j", &core_untouched)
            .await
            .unwrap();
        let [hold] = holds.as_slice() else {
            panic!("the attributed rust-tests lane is held: {holds:?}");
        };
        assert_eq!(hold.key.check_name, "rust-tests");
        assert!(matches!(
            hold.evidence.origin,
            super::super::store::HoldOrigin::Result { .. }
        ));

        // Main's rust-lint run at c2, which carries its lint result file.
        run_lanes(
            &db,
            None,
            CheckConsumer::MainCadence,
            &c2,
            "a2",
            &[FakeLane {
                plan: lane_plan("rust-lint", "bun run check:rust", "linux"),
                input: "main-rust-lint".into(),
                exit: 1,
                output: format!("{RUST_LINT_380168}{RUST_LINT_380168_RESULT}\n"),
            }],
            "linux",
        )
        .await;
        let (resources_break, _) = stored("rust-lint", c2.clone()).await;
        // The structured list rides beside the signature; every hold below is
        // decided exactly as it was before rust-lint wrote one.
        let recorded: StoredCompileEvidence = serde_json::from_str(
            &db.query_opt_text(
                "SELECT compile_diagnostic_json FROM check_result_observations
                 WHERE check_name='rust-lint' AND commit_sha=?1",
                (c2.clone(),),
            )
            .await
            .unwrap()
            .unwrap(),
        )
        .unwrap();
        assert!(matches!(
            &recorded,
            StoredCompileEvidence::Failed { fingerprint: Some(_), diagnostics, .. }
                if diagnostics.len() == 1 && diagnostics[0].package.as_deref() == Some("cairn-resources")
        ));
        assert_eq!(
            resources_break.targets,
            CompileTargets::from([("cairn-resources".into(), [CompileTarget::LibTest].into())])
        );
        assert_eq!(
            resources_break
                .fingerprint
                .diagnostics
                .first()
                .unwrap()
                .code,
            "E0425"
        );

        // On c2 only the E0425 break applies: c2 edited E0061's file.
        let gate = gate_at(&lint_untouched, "unrelated.txt");
        let held = gate.refresh().await;
        assert_eq!(held.keys().collect::<Vec<_>>(), ["rust-lint"]);
        assert_eq!(
            held["rust-lint"]
                .fingerprint
                .diagnostics
                .first()
                .unwrap()
                .code,
            "E0425"
        );
        // The failing file, any file of the failing crate, the lockfile, and
        // any crate the failing crate builds against run.
        for (head, changed) in [
            (&lint_file, node),
            (&lint_crate, "src-tauri/os/cairn-resources/src/lib.rs"),
            (&lint_lock, "src-tauri/Cargo.lock"),
            (&lint_dependency, "src-tauri/os/cairn-core/src/issue.rs"),
            (&lint_transitive, "src-tauri/os/cairn-common/src/lib.rs"),
        ] {
            assert!(
                held_lanes(head.clone(), changed).await.is_empty(),
                "{changed}"
            );
        }

        // The turn-end gate's admission hold, as it settles one for a lane
        // with a placeable platform (that narrowing is covered by
        // `a_held_review_lane_never_reaches_the_fleet_and_its_siblings_still_run`,
        // whose host is the one placeable platform; this lane is Linux-only).
        let reason = gate
            .for_lane("rust-lint")
            .await
            .expect("main's rust-lint break holds the review rust-lint lane");
        assert!(reason.line().contains("Held: main does not compile"));
        assert!(gate
            .settle(
                "j",
                "a1",
                "rust-lint",
                "review-lint",
                reason,
                super::super::store::HoldOrigin::Admission,
            )
            .await
            .unwrap());
        let lint = lane_plan("rust-lint", "bun run check:rust", "linux");

        let review_lanes = [
            FakeLane {
                plan: lint.clone(),
                input: "review-lint".into(),
                exit: 0,
                output: "ok".into(),
            },
            FakeLane {
                plan: lane_plan("frontend-tests", "run frontend-tests", "linux"),
                input: "review-frontend".into(),
                exit: 0,
                output: "ok".into(),
            },
        ];
        let (outcomes, executed) = run_lanes(
            &db,
            Some(&orch),
            CheckConsumer::TurnEnd,
            &lint_untouched,
            "a1",
            &review_lanes,
            "linux",
        )
        .await;
        assert_eq!(executed, ["frontend-tests"]);
        assert_eq!(
            outcomes[0].failure_kind,
            Some(CheckFailureKind::BaseCompileHeld)
        );
        assert_eq!(observations("rust-lint", lint_untouched.clone()).await, 0);
        // Main and manual cadences on the held head run it.
        for consumer in [CheckConsumer::Requested, CheckConsumer::MainCadence] {
            let (_, executed) = run_lanes(
                &db,
                None,
                consumer,
                &lint_untouched,
                "a1",
                &review_lanes[..1],
                "linux",
            )
            .await;
            assert_eq!(executed, ["rust-lint"], "{consumer:?}");
        }

        // Recovery is platform-strict: once main passes rust-lint past the
        // break, only a Linux pass clears the Linux lane.
        let at_tip = |proofs: HashMap<String, LaneProof>| {
            let (db, jj, repository, tip) = (&db, &jj, &repository, c3.as_str());
            async move {
                evaluate(
                    Evaluation {
                        db,
                        project: "p",
                        project_key: "cairn",
                        jj,
                        repository,
                        head: tip,
                        default_tip: tip,
                        now_ms: chrono::Utc::now().timestamp_millis(),
                    },
                    &proofs,
                    CompileMatch::Admission(None),
                )
                .await
                .unwrap()
            }
        };
        assert!(at_tip(gate.proofs.clone()).await.contains_key("rust-lint"));
        for (platform, input) in [("macos", "main-lint-mac"), ("linux", "main-lint-linux")] {
            run_lanes(
                &db,
                None,
                CheckConsumer::MainCadence,
                &c3,
                "a2",
                &[FakeLane {
                    plan: lane_plan("rust-lint", "bun run check:rust", platform),
                    input: input.into(),
                    exit: 0,
                    output: "ok".into(),
                }],
                platform,
            )
            .await;
            let platforms = db
                .query_all(
                    "SELECT verdict_platform FROM check_result_observations
                     WHERE check_name='rust-lint' AND commit_sha=?1 AND verdict='passed'",
                    cairn_db::turso::params![c3.as_str()],
                    |row| row.text(0),
                )
                .await
                .unwrap();
            assert!(platforms.iter().any(|p| p == platform), "{platforms:?}");
            let still_held = at_tip(gate.proofs.clone()).await.contains_key("rust-lint");
            assert_eq!(still_held, platform == "macos", "after the {platform} pass");
        }
    }

    /// A recheck keeps a hold only on what the held lane proved. Main recorded
    /// one signature twice on Linux: as a `(lib)` failure of a library check
    /// and as a `(lib test)` failure of a test build. A newer pass of the
    /// library check answers its own witness, so a library-only lane is
    /// released, as a fresh admission would place it, while a lane that builds
    /// the tests stays held. A hold recorded without its proof fails open.
    #[tokio::test]
    async fn a_recheck_judges_a_hold_by_the_proof_that_admitted_it() {
        use super::super::store;
        use cairn_core_base::storage::RowExt;
        use std::sync::Arc;

        const TEST_COMMAND: &str = "cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core";
        let bin = cairn_core_base::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let broken = commit_broken_main(project.path());
        let git = |args: &[&str]| cairn_core_base::jj::tests::git_stdout(project.path(), args);
        let commit_file = |file: &str| {
            std::fs::write(project.path().join(file), "// edit").unwrap();
            git(&["add", "-A"]);
            git(&["commit", "-m", file]);
            git(&["rev-parse", "HEAD"]).trim().to_string()
        };
        let tip = commit_file("advance.txt");
        git(&["checkout", "-b", "review", &tip]);
        let head = commit_file("unrelated.txt");

        let db = Arc::new(
            LocalDb::open_migrated_for_test(home.path().join("recheck-proof.db"))
                .await
                .unwrap(),
        );
        db.execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','w','Project','cairn','{repo}','{tip}',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',1,'I','active','active','none',1,1);
             INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('e','r','i','p','running',1,1);
             INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES('j','p','i','e','running','builder','builder','{head}',1,1);
             INSERT INTO turn_end_check_attempts(id,job_id,state,created_at,updated_at)
               VALUES('a1','j','running',1,1);",
            repo = project.path().to_string_lossy(),
        ))
        .await
        .unwrap();
        let now = chrono::Utc::now().timestamp_millis();
        let record =
            |id: &'static str, check: &'static str, at: &str, exit: i64, evidence: String| {
                let (db, at) = (db.clone(), at.to_string());
                async move {
                    db.execute(
                        "INSERT INTO check_result_observations
                     (id, project_id, commit_sha, tree_hash, check_name, input_hash,
                      environment_fingerprint, exit_code, verdict, complete, reusable,
                      parser_version, result_schema_version, ran_at, duration_ms, cadence,
                      output_tail, verdict_platform, compile_diagnostic_json)
                     VALUES(?1,'p',?2,'tree',?3,?1,'env',?4,?5,1,1,1,1,?6,5,'main','','linux',?7)",
                        cairn_db::turso::params![
                            id,
                            at.as_str(),
                            check,
                            exit,
                            if exit == 0 { "passed" } else { "failed" },
                            now,
                            evidence
                        ],
                    )
                    .await
                    .unwrap();
                }
            };
        let failed = |command: &str, kind: &str| {
            let output = format!(
                "{SOURCE_ERROR}error: could not compile `cairn-core` ({kind}) due to 1 previous error"
            );
            let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
            serde_json::to_string(&super::super::StoredCompileEvidence::Failed {
                fingerprint: Some(failure.fingerprint),
                command: command.into(),
                cargo_packages: BTreeSet::new(),
                targets: failure.targets,
                diagnostics: Vec::new(),
                diagnostics_omitted: 0,
            })
            .unwrap()
        };
        record(
            "library-break",
            "macos-compile",
            &broken,
            101,
            failed(MAIN_COMPILE_COMMAND, "lib"),
        )
        .await;
        record(
            "test-break",
            "external-host",
            &broken,
            101,
            failed(TEST_COMMAND, "lib test"),
        )
        .await;

        let search = Arc::new(
            cairn_core_base::storage::SearchIndex::open_or_create(home.path().join("search"))
                .unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(db.clone(), search)),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(bin.clone())
        .build();
        let jj = cairn_core_base::jj::environment(&bin, home.path());
        let repository =
            cairn_core_base::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let tests_proof = LaneProof {
            platforms: BTreeSet::from(["linux".to_string()]),
            compile: RustCompileProof {
                crates: BTreeSet::from(["cairn-core".to_string()]),
                lib_tests: BTreeSet::from(["cairn-core".to_string()]),
                ..Default::default()
            },
        };
        let gate = super::super::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([
                (
                    "library-lane".to_string(),
                    library_proof(&["linux"], &["cairn-core"]),
                ),
                ("tests-lane".to_string(), tests_proof.clone()),
                ("legacy-lane".to_string(), tests_proof),
            ]),
        };
        // The legacy lane's hold is settled the way one was before holds
        // carried their proof: by a gate that records none.
        let proofless = super::super::ReviewCompileGate {
            proofs: HashMap::new(),
            ..gate.clone()
        };
        for lane in ["library-lane", "tests-lane", "legacy-lane"] {
            let reason = gate
                .for_lane(lane)
                .await
                .unwrap_or_else(|| panic!("{lane} is held"));
            let settling = if lane == "legacy-lane" {
                &proofless
            } else {
                &gate
            };
            assert!(settling
                .settle(
                    "j",
                    "a1",
                    lane,
                    "input",
                    reason,
                    store::HoldOrigin::Admission
                )
                .await
                .unwrap());
        }
        let legacy: String = db
            .query_one(
                "SELECT fingerprint_json FROM check_compile_holds WHERE check_name='legacy-lane'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert!(!legacy.contains("\"proof\""), "{legacy}");

        // The library check passes on main past the break.
        let passed = serde_json::to_string(&super::super::StoredCompileEvidence::Passed {
            command: MAIN_COMPILE_COMMAND.into(),
            compiled_crates: BTreeSet::from(["cairn-core".into()]),
        })
        .unwrap();
        record("library-pass", "macos-compile", &tip, 0, passed).await;
        assert!(
            gate.for_lane("library-lane").await.is_none(),
            "a fresh admission places"
        );
        assert!(gate.for_lane("tests-lane").await.is_some());

        // A wave in flight keeps the rearm from spawning.
        let slot = orch.try_begin_turn_end_checks("j", "a1").ok().unwrap();
        let _ = super::super::recheck_compile_holds(&orch, Some("p"), None).await;
        let held = store::held_for_head(&db, "j", &head).await.unwrap();
        assert_eq!(
            held.iter()
                .map(|hold| hold.key.check_name.as_str())
                .collect::<Vec<_>>(),
            ["tests-lane"]
        );
        let demands = store::pending_rearms(&db, Some("p")).await.unwrap();
        let mut released = demands
            .iter()
            .flat_map(|demand| demand.lanes.iter().map(|lane| lane.check_name.as_str()))
            .collect::<Vec<_>>();
        released.sort_unstable();
        assert_eq!(released, ["legacy-lane", "library-lane"]);
        drop(slot);
    }

    #[test]
    fn absolute_windows_diagnostic_paths_need_a_measured_root() {
        let repo_path = "src-tauri/os/cairn-core/src/lib.rs";
        let entries = [(repo_path.into(), "blob".into())];
        let path = r"C:\cell\checkout\src-tauri\os\cairn-core\src\lib.rs";
        assert_eq!(
            normalize_source_path(path, Some(r"C:\cell\checkout"), &entries).as_deref(),
            Some(repo_path)
        );
        assert!(normalize_source_path(path, None, &entries).is_none());
        assert!(normalize_source_path(path, Some(r"C:\different-cell"), &entries).is_none());
    }

    #[test]
    fn measurements_normalize_to_the_same_source_failure() {
        let entries = [
            (
                "src-tauri/os/cairn-core/src/pages/read.rs".into(),
                "read".into(),
            ),
            (
                "src-tauri/os/cairn-core/src/mcp/api_client.rs".into(),
                "api".into(),
            ),
        ];
        let lib = "error: could not compile \x60cairn-core\x60 (lib) due to 1 previous error";
        let lib_test =
            "error: could not compile \x60cairn-core\x60 (lib test) due to 1 previous error";
        let mac = format!("{SOURCE_ERROR}{SOURCE_ERROR}{lib}\n{lib_test}\nExit code: 101");
        let linux = format!(
            "{SOURCE_ERROR}{lib}\nerror: script \x60check:external-host\x60 exited with code 101"
        );
        let parse = |text| {
            compile_failure(text, |path| normalize_source_path(path, None, &entries))
                .unwrap()
                .fingerprint
        };
        let observed = parse(&mac);
        assert_eq!(observed, parse(&linux));
        assert_eq!(observed.diagnostics.first().unwrap().sites.len(), 2);
        let clipped = format!("…\n{linux}");
        assert!(
            compile_failure(&clipped, |path| normalize_source_path(path, None, &entries)).is_none()
        );
    }
}
