//! Prove a main compile break applies to a sealed head before offering work.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::path::Path;

use serde::{Deserialize, Serialize};

use crate::execution::checks::{compile_fingerprint, CompileFingerprint};
use crate::execution::checks_main::first_parent_ancestry;
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::execution::main_incidents_store::open_repair_for_observation;
use crate::jj::{self, JjEnv};
use crate::storage::LocalDb;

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

/// The placement question's viable platforms and the crates the resolved
/// invocation is certain to build, not the larger impact closure.
#[derive(Clone)]
pub(crate) struct LaneProof {
    pub(crate) platforms: BTreeSet<String>,
    pub(crate) crates: BTreeSet<String>,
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
        let mut by_commit: HashMap<&str, Vec<(usize, CompileFingerprint)>> = HashMap::new();
        for (idx, row) in observations
            .iter()
            .enumerate()
            .filter(|(_, row)| !row.passed)
        {
            if let Some(fingerprint) = raw_fingerprint_for_row(row) {
                by_commit
                    .entry(&row.commit)
                    .or_default()
                    .push((idx, fingerprint));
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
            for (idx, row) in rows {
                let packages = match &observations[idx].evidence {
                    Some(super::StoredCompileEvidence::Failed { cargo_packages, .. }) => {
                        cargo_packages.clone()
                    }
                    _ => {
                        crate::execution::checks::reported_cargo_packages(&observations[idx].output)
                    }
                };
                let Some(fingerprint) = normalize_fingerprint(row, &entries, &inputs, &packages)
                else {
                    continue;
                };
                let sites = fingerprint
                    .diagnostics
                    .iter()
                    .flat_map(|d| d.sites.iter().map(|(path, _, _)| path.clone()))
                    .collect::<BTreeSet<_>>();
                let Some(roots) = inputs.diagnostic_crate_roots(
                    fingerprint.crates.iter().map(String::as_str),
                    sites.iter().map(String::as_str),
                ) else {
                    continue;
                };
                if !policy::touches_compile_inputs(&changes, &roots, &sites) {
                    failures.push(Witness {
                        row: idx,
                        fingerprint,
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
            let Ok(entries) = jj::tree_entries(&jj, &repository, &row.commit) else {
                continue;
            };
            let blobs = TreeBlobs {
                jj: &jj,
                repository: &repository,
            };
            let tree = TreeSnapshot::new(Some(&entries), &blobs);
            let inputs = ResolvedInputs::rust_for_tree(&tree);
            let Some(members) = inputs.rust_members() else {
                continue;
            };
            let Some((roots, tests)) =
                crate::execution::selection::declarative_cargo_roots(command, &members)
            else {
                continue;
            };
            if let Some(crates) = inputs.guaranteed_rust_compile(&roots, tests, &tree) {
                pass_crates
                    .entry(row.id.clone())
                    .or_default()
                    .extend(crates);
            }
        }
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
            .push(&observations[witnessed.row]);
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
        for (fingerprint, group) in &grouped {
            if signature.is_some_and(|wanted| wanted != *fingerprint)
                || fingerprint.crates.is_disjoint(&lane.crates)
            {
                continue;
            }
            let covered = policy::covered_platforms(
                group,
                &passes,
                &depth,
                &viable,
                |pass, failed| {
                    pass_crates
                        .get(&pass.id)
                        .is_some_and(|crates| fingerprint.crates.is_subset(crates))
                        && matches!((&pass.evidence, &failed.evidence),
                    (Some(super::StoredCompileEvidence::Passed { command: pass, .. }),
                     Some(super::StoredCompileEvidence::Failed { command: failed, .. })) if pass == failed)
                },
            );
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

fn raw_fingerprint_for_row(row: &Candidate) -> Option<CompileFingerprint> {
    match &row.evidence {
        Some(super::StoredCompileEvidence::Failed { fingerprint, .. }) => Some(fingerprint.clone()),
        None if row.output.chars().count() < crate::execution::checks::OUTPUT_TAIL_CHARS
            && !row.output.contains('…') =>
        {
            compile_fingerprint(&row.output, |path| Some(path.to_string()))
        }
        _ => None,
    }
}

pub(super) fn normalize_fingerprint(
    mut fingerprint: CompileFingerprint,
    entries: &[(String, String)],
    inputs: &ResolvedInputs,
    packages: &BTreeSet<(String, String)>,
) -> Option<CompileFingerprint> {
    let measured_roots = packages
        .iter()
        .filter_map(|(name, absolute)| {
            let root = inputs.rust_crate_root(name)?.trim_end_matches('/');
            let prefix = absolute.strip_suffix(root)?;
            prefix.ends_with('/').then_some(prefix)
        })
        .collect::<BTreeSet<_>>();
    let resolve = |path: &str| {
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
    };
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
        crate::jj::tests::init_project(repo);
        let git = |args: &[&str]| crate::jj::tests::git_stdout(repo, args);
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
        serde_json::to_string(&super::super::StoredCompileEvidence::Failed {
            fingerprint: compile_fingerprint(&output, |path| Some(path.into())).unwrap(),
            command: MAIN_COMPILE_COMMAND.into(),
            cargo_packages: BTreeSet::new(),
        })
        .unwrap()
    }

    #[tokio::test]
    async fn the_sealed_review_tree_is_held_only_for_unmodified_main_compile_evidence() {
        let bin = crate::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let repo = project.path();
        let git = |args: &[&str]| crate::jj::tests::git_stdout(repo, args);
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
        let jj = crate::jj::environment(&bin, home.path());
        let repo = crate::jj::coordinate_repository(&jj, home.path(), repo).unwrap();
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
                LaneProof {
                    platforms: platforms.iter().map(|p| p.to_string()).collect(),
                    crates: BTreeSet::from(["cairn-core".into()]),
                },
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
        use crate::storage::RowExt;
        use cairn_config::project_source::ConfigRevision;
        use std::sync::{Arc, Mutex};

        let bin = crate::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| crate::jj::tests::git_stdout(project.path(), args);
        git(&["checkout", "-b", "review", &base]);
        std::fs::write(project.path().join("unrelated.txt"), "// edit").unwrap();
        git(&["add", "-A"]);
        git(&["commit", "-m", "review"]);
        let head = git(&["rev-parse", "HEAD"]).trim().to_string();
        let jj = crate::jj::environment(&bin, home.path());
        let repository =
            crate::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();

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
            crate::storage::SearchIndex::open_or_create(home.path().join("search")).unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(crate::db::DbState::new(db.clone(), search)),
            Arc::new(crate::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::resource_support::testing::port(),
        )
        .build();
        let proof = |krate: &str| LaneProof {
            platforms: BTreeSet::from([host.to_string()]),
            crates: BTreeSet::from([krate.to_string()]),
        };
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
                            Ok::<_, String>(crate::mcp::handlers::run::CheckExecResult {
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
        use crate::storage::RowExt;
        use cairn_config::project_source::ConfigRevision;
        use std::sync::Arc;

        let bin = crate::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| crate::jj::tests::git_stdout(project.path(), args);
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
            crate::storage::SearchIndex::open_or_create(home.path().join("search")).unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(crate::db::DbState::new(db.clone(), search)),
            Arc::new(crate::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::resource_support::testing::port(),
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
                        Ok::<_, String>(crate::mcp::handlers::run::CheckExecResult {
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

        let bin = crate::jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let project = tempfile::tempdir().unwrap();
        let base = commit_broken_main(project.path());
        let git = |args: &[&str]| crate::jj::tests::git_stdout(project.path(), args);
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
            crate::storage::SearchIndex::open_or_create(home.path().join("search")).unwrap(),
        );
        let orch = crate::orchestrator::Orchestrator::builder(
            Arc::new(crate::db::DbState::new(db.clone(), search)),
            Arc::new(crate::services::testing::TestServicesBuilder::new().build()),
            home.path().to_path_buf(),
            crate::resource_support::testing::port(),
        )
        .jj_binary_path(bin.clone())
        .build();

        let jj = crate::jj::environment(&bin, home.path());
        let repository =
            crate::jj::coordinate_repository(&jj, home.path(), project.path()).unwrap();
        let gate = super::super::ReviewCompileGate {
            db: db.clone(),
            project: "p".into(),
            project_key: "cairn".into(),
            jj,
            repository,
            head: head.clone(),
            proofs: HashMap::from([(
                "rust-tests".to_string(),
                LaneProof {
                    platforms: BTreeSet::from([host.to_string()]),
                    crates: BTreeSet::from(["cairn-core".into()]),
                },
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
            compile_fingerprint(text, |path| normalize_source_path(path, None, &entries)).unwrap()
        };
        let observed = parse(&mac);
        assert_eq!(observed, parse(&linux));
        assert_eq!(observed.diagnostics.first().unwrap().sites.len(), 2);
        let clipped = format!("…\n{linux}");
        assert!(
            compile_fingerprint(&clipped, |path| normalize_source_path(path, None, &entries))
                .is_none()
        );
    }
}
