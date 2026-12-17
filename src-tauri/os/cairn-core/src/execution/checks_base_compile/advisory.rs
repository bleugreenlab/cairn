//! Read-only attribution for authoring sessions and managed run results.

use std::collections::{BTreeMap, BTreeSet};
use std::path::Path;

use crate::execution::checks::{
    cargo_json_compile_errors, human_compile_errors, reported_cargo_packages, rust_error_code,
    CompileErrorRecord, CompileFingerprint, CompileSite, RustcSpan, StoredCompileEvidence,
};
use crate::execution::checks_main::{first_parent_ancestry, MainChain};
use crate::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};
use crate::execution::main_incidents_store::{
    compile_incident_links, filed_compile_observations, FiledCompileObservation,
};
use crate::orchestrator::Orchestrator;
use cairn_core_base::jj::{self, JjEnv};
use cairn_core_base::storage::LocalDb;

use super::evaluator::{
    compile_pass_crates, fingerprint_sites, normalize_fingerprint, pass_covers, source_resolver,
    unchanged_compile_inputs,
};
use super::{candidates, policy, Candidate, PLATFORMS};

pub(crate) struct CompileAdvisory {
    pub(crate) incident_uri: String,
    fixes: Vec<String>,
    site: CompileSite,
    code: String,
    platform: &'static str,
}

impl CompileAdvisory {
    pub(crate) fn launch_line(&self) -> String {
        self.line("Active main compile incident", true)
    }

    pub(crate) fn run_line(&self) -> String {
        self.line("Matches active main compile incident", false)
    }

    fn line(&self, lead: &str, show_platform: bool) -> String {
        let scope = if show_platform {
            format!(", observed on {}", self.platform)
        } else {
            String::new()
        };
        let mut line = format!(
            "{lead} {}: \x60{}:{}\x60 ({}{scope}).",
            self.incident_uri, self.site.file, self.site.line, self.code
        );
        if !self.fixes.is_empty() {
            let shown = self
                .fixes
                .iter()
                .take(3)
                .map(String::as_str)
                .collect::<Vec<_>>();
            line.push_str(if self.fixes.len() == 1 {
                " Fix: "
            } else {
                " Fixes: "
            });
            line.push_str(&shown.join(", "));
            if self.fixes.len() > shown.len() {
                line.push_str(&format!(" (+{} more)", self.fixes.len() - shown.len()));
            }
            line.push('.');
        }
        line
    }
}

pub(crate) async fn launch_advisory(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    base_ref: &str,
    base: &str,
    head: &str,
) -> Option<CompileAdvisory> {
    lookup(orch, db, project, base_ref, base, head, None).await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_advisory(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    base_ref: &str,
    base: &str,
    head: &str,
    platform: &str,
    output: &str,
) -> Option<CompileAdvisory> {
    if !PLATFORMS.contains(&platform) {
        return None;
    }
    let (fingerprint, structured) = match human_compile_errors(output) {
        Some((fingerprint, records)) => (Some(fingerprint), records),
        None => (None, cargo_json_compile_errors(output)?),
    };
    let item = RawItem {
        platform: platform.to_string(),
        fingerprint,
        structured,
        packages: reported_cargo_packages(output),
    };
    lookup(orch, db, project, base_ref, base, head, Some(item)).await
}

struct RawItem {
    platform: String,
    fingerprint: Option<CompileFingerprint>,
    structured: Vec<CompileErrorRecord>,
    packages: BTreeSet<(String, String)>,
}

struct Item {
    platform: String,
    fingerprint: Option<CompileFingerprint>,
    errors: Vec<CompileErrorRecord>,
}

impl RawItem {
    fn normalize(self, entries: &[(String, String)], inputs: &ResolvedInputs) -> Option<Item> {
        let resolve = source_resolver(entries, inputs, &self.packages);
        let fingerprint = self
            .fingerprint
            .and_then(|raw| normalize_fingerprint(raw, entries, inputs, &self.packages));
        let errors = self
            .structured
            .into_iter()
            .filter_map(|error| normalize_error(error, &resolve))
            .collect::<Vec<_>>();
        if errors.is_empty() {
            return None;
        }
        Some(Item {
            platform: self.platform,
            fingerprint,
            errors,
        })
    }
}

async fn lookup(
    orch: &Orchestrator,
    db: &LocalDb,
    project: &str,
    base_ref: &str,
    base: &str,
    head: &str,
    item: Option<RawItem>,
) -> Option<CompileAdvisory> {
    if !commit_id(base) || !commit_id(head) {
        return None;
    }
    let default = crate::orchestrator::base_advance::load_project_default_branch(
        db,
        &orch.config_dir,
        project,
    )
    .await
    .ok()??;
    if base_ref != default {
        return None;
    }
    let path = db
        .query_opt_text(
            "SELECT repo_path FROM projects WHERE id=?1",
            (project.to_string(),),
        )
        .await
        .ok()??;
    let jj = jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let repository = jj::project_store_dir(&orch.config_dir, Path::new(&path));
    if !jj::is_jj_dir(&repository) {
        return None;
    }
    let tip = cairn_vcs::resolve_coordinate(&repository, &default)
        .await
        .ok()?;
    if !commit_id(&tip) {
        return None;
    }
    let coords = Coordinates {
        jj,
        repository,
        head: head.into(),
        base: base.into(),
        tip,
    };
    let advisory = evaluate(
        db,
        project,
        &coords,
        item,
        chrono::Utc::now().timestamp_millis(),
    )
    .await?;
    // Resolution can race a lookup. Never publish against a tip that moved
    // while checking the evidence.
    let current = cairn_vcs::resolve_coordinate(&coords.repository, &default)
        .await
        .ok()?;
    (current == coords.tip).then_some(advisory)
}

#[derive(Clone)]
struct Coordinates {
    jj: JjEnv,
    repository: std::path::PathBuf,
    head: String,
    base: String,
    tip: String,
}

impl Coordinates {
    fn chain(&self) -> Option<MainChain> {
        let jj = self
            .jj
            .pin_immutable_read(&self.repository, &[&self.head, &self.base, &self.tip])
            .ok()?;
        if !self.contains(&jj, &self.head, &self.base)? {
            return None;
        }
        let chain = first_parent_ancestry(&jj, &self.repository, &self.tip).ok()?;
        chain.depth(&self.base)?;
        Some(chain)
    }

    fn contains(&self, jj: &JjEnv, revision: &str, ancestor: &str) -> Option<bool> {
        let bases = jj::merge_bases(jj, &self.repository, revision, ancestor).ok()?;
        let [base] = bases.as_slice() else {
            return None;
        };
        Some(base == ancestor)
    }

    fn has_repair_landing(&self, observed: &str, commits: &[String]) -> Option<bool> {
        let mut pins = vec![
            self.head.as_str(),
            self.base.as_str(),
            self.tip.as_str(),
            observed,
        ];
        for commit in commits {
            if !commit_id(commit) {
                return None;
            }
            pins.push(commit);
        }
        let jj = self.jj.pin_immutable_read(&self.repository, &pins).ok()?;
        for commit in commits {
            // A merge already present in the failing tree cannot be its repair.
            if self.contains(&jj, observed, commit)? {
                continue;
            }
            for revision in [&self.head, &self.base, &self.tip] {
                if self.contains(&jj, revision, commit)? {
                    return Some(true);
                }
            }
        }
        Some(false)
    }
}

fn commit_id(value: &str) -> bool {
    matches!(value.len(), 40 | 64) && value.bytes().all(|b| b.is_ascii_hexdigit())
}

struct Witness {
    issue: String,
    row: Candidate,
    fingerprint: Option<CompileFingerprint>,
    errors: Vec<CompileErrorRecord>,
    crates: BTreeSet<String>,
}

async fn evaluate(
    db: &LocalDb,
    project: &str,
    coords: &Coordinates,
    item: Option<RawItem>,
    now_ms: i64,
) -> Option<CompileAdvisory> {
    let read = coords.clone();
    let chain = tokio::task::spawn_blocking(move || read.chain())
        .await
        .ok()??;
    let base_depth = chain.depth(&coords.base)?;
    let all_commits = chain.commits().map(str::to_string).collect::<Vec<_>>();
    let base_commits = all_commits
        .iter()
        .filter(|commit| chain.depth(commit).is_some_and(|depth| depth >= base_depth))
        .cloned()
        .collect::<Vec<_>>();
    let filed = filed_compile_observations(db, project, &base_commits)
        .await
        .ok()?;
    if filed.is_empty() {
        return None;
    }
    let observations = candidates(db, project, &all_commits, now_ms).await.ok()?;
    let read = coords.clone();
    let matches = tokio::task::spawn_blocking(move || {
        prove_matches(&read, &chain, filed, &observations, item)
    })
    .await
    .ok()??;
    for MatchedSite {
        issue,
        observed,
        platform,
        code,
        site,
    } in matches
    {
        let Some(links) = compile_incident_links(db, project, &issue).await.ok()? else {
            continue;
        };
        if !links.landings.is_empty() {
            let read = coords.clone();
            let commits = links.landings.clone();
            if tokio::task::spawn_blocking(move || read.has_repair_landing(&observed, &commits))
                .await
                .ok()??
            {
                continue;
            }
            if compile_incident_links(db, project, &issue)
                .await
                .ok()?
                .as_ref()
                != Some(&links)
            {
                continue;
            }
        }
        return Some(CompileAdvisory {
            incident_uri: links.uri,
            fixes: links.fixes,
            site,
            code,
            platform,
        });
    }
    None
}

struct MatchedSite {
    issue: String,
    observed: String,
    platform: &'static str,
    code: String,
    site: CompileSite,
}

fn prove_matches(
    coords: &Coordinates,
    chain: &MainChain,
    filed: Vec<FiledCompileObservation>,
    observations: &[Candidate],
    item: Option<RawItem>,
) -> Option<Vec<MatchedSite>> {
    let jj = coords
        .jj
        .pin_immutable_read(
            &coords.repository,
            &[&coords.head, &coords.base, &coords.tip],
        )
        .ok()?;
    let repository = &coords.repository;
    let blobs = TreeBlobs {
        jj: &jj,
        repository,
    };
    let item = match item {
        Some(item) => {
            let entries = jj::tree_entries(&jj, repository, &coords.head).ok()?;
            let inputs = ResolvedInputs::rust_for_tree(&TreeSnapshot::new(Some(&entries), &blobs));
            Some(item.normalize(&entries, &inputs)?)
        }
        None => None,
    };
    let mut witnesses: Vec<_> = filed
        .into_iter()
        .filter_map(|row| build_witness(coords, &jj, row))
        .collect();
    witnesses.sort_by_key(|w| {
        (
            chain.depth(&w.row.commit),
            std::cmp::Reverse(w.row.ran_at),
            w.row.id.clone(),
            w.issue.clone(),
        )
    });
    let commands = witnesses
        .iter()
        .filter_map(|w| match &w.row.evidence {
            Some(StoredCompileEvidence::Failed { command, .. }) => Some(command.as_str()),
            _ => None,
        })
        .collect();
    let pass_crates = compile_pass_crates(&jj, repository, observations, &commands);
    let passes = observations
        .iter()
        .filter(|row| row.passed)
        .collect::<Vec<_>>();
    let depth: BTreeMap<_, _> = chain
        .commits()
        .filter_map(|commit| Some((commit, chain.depth(commit)?)))
        .collect();
    let mut matches = Vec::new();
    let mut seen = BTreeSet::new();
    for witness in &witnesses {
        if seen.contains(&witness.issue) {
            continue;
        }
        // Launch reports only the observed platform. Result delivery may
        // extrapolate using the review evaluator's corroboration rule.
        let platform = item
            .as_ref()
            .map_or(witness.row.platform, |item| item.platform.as_str());
        let group = if let Some(signature) = &witness.fingerprint {
            witnesses
                .iter()
                .filter(|other| {
                    other.issue == witness.issue
                        && other.crates == witness.crates
                        && other.fingerprint.as_ref() == Some(signature)
                })
                .map(|other| &other.row)
                .collect::<Vec<_>>()
        } else {
            vec![&witness.row]
        };
        let covered = policy::covered_platforms_with_recovery(
            &group,
            &passes,
            &depth,
            &BTreeSet::from([platform]),
            |pass, failed| pass_covers(pass, failed, &witness.crates, &pass_crates),
            |pass, failed| pass.commit == failed.commit && pass.ran_at >= failed.ran_at,
        );
        if !covered
            .get(platform)
            .is_some_and(|row| row.id == witness.row.id)
        {
            continue;
        }
        let display = match &item {
            Some(item) => matching_site(witness, item),
            None => witness.errors.iter().find_map(|error| {
                display_site(error, &error.primary)
                    .or_else(|| display_site(error, &error.secondary))
            }),
        };
        if let Some((code, site)) = display {
            seen.insert(witness.issue.clone());
            matches.push(MatchedSite {
                issue: witness.issue.clone(),
                observed: witness.row.commit.clone(),
                platform: witness.row.platform,
                code,
                site,
            });
        }
    }
    Some(matches)
}

fn build_witness(
    coords: &Coordinates,
    jj: &JjEnv,
    row: FiledCompileObservation,
) -> Option<Witness> {
    let platform = *PLATFORMS
        .iter()
        .find(|&&platform| platform == row.platform)?;
    let repository = &coords.repository;
    let entries = jj::tree_entries(jj, repository, &row.commit).ok()?;
    let blobs = TreeBlobs { jj, repository };
    let inputs = ResolvedInputs::rust_for_tree(&TreeSnapshot::new(Some(&entries), &blobs));
    let StoredCompileEvidence::Failed {
        cargo_packages,
        diagnostics,
        command,
        ..
    } = &row.evidence
    else {
        return None;
    };
    if command.trim().is_empty() {
        return None;
    }
    let resolve = source_resolver(&entries, &inputs, cargo_packages);
    let fingerprint = match row.evidence.failure() {
        Some(failure) => Some(normalize_fingerprint(
            failure.fingerprint,
            &entries,
            &inputs,
            cargo_packages,
        )?),
        None => None,
    };
    let mut sites = fingerprint
        .as_ref()
        .map(fingerprint_sites)
        .unwrap_or_default();
    let mut crates = fingerprint
        .as_ref()
        .map(|fp| fp.crates.clone())
        .unwrap_or_default();
    let mut errors = Vec::new();
    let older = fingerprint
        .as_ref()
        .into_iter()
        .flat_map(fingerprint_errors)
        .collect::<Vec<_>>();
    for diagnostic in diagnostics {
        let Some(code) = diagnostic
            .code
            .as_ref()
            .filter(|code| rust_error_code(code))
        else {
            continue;
        };
        let Some(error) = normalize_error(
            CompileErrorRecord {
                code: code.clone(),
                message: diagnostic.message.clone(),
                primary: vec![stored_site(&diagnostic.primary)],
                secondary: diagnostic.secondary.iter().map(stored_site).collect(),
            },
            &resolve,
        ) else {
            continue;
        };
        if fingerprint.is_none() {
            let Some(package) = &diagnostic.package else {
                return None;
            };
            crates.insert(package.clone());
        }
        let mut error = error;
        // Persisted structured spans carry lines. Where a text site confirms
        // the same diagnostic, retain its column rather than weakening it.
        for site in error.primary.iter_mut().chain(&mut error.secondary) {
            let columns = older
                .iter()
                .filter(|text| same_error(text, &error.code, &error.message))
                .flat_map(|text| &text.secondary)
                .filter(|text| text.file == site.file && text.line == site.line)
                .filter_map(|text| text.column)
                .collect::<BTreeSet<_>>();
            if columns.len() == 1 {
                site.column = columns.first().copied();
            }
            sites.insert(site.file.clone());
        }
        errors.push(error);
    }
    for old in older {
        if !errors.iter().any(|error| {
            same_error(error, &old.code, &old.message)
                && error
                    .primary
                    .iter()
                    .any(|primary| old.secondary.iter().any(|site| overlaps(primary, site)))
        }) {
            errors.push(old);
        }
    }
    if crates.is_empty() || errors.is_empty() || sites.is_empty() {
        return None;
    }
    for revision in [&coords.base, &coords.tip] {
        let changes = jj::immutable_changed_paths(jj, repository, &row.commit, revision).ok()?;
        if !unchanged_compile_inputs(&inputs, &crates, &sites, &changes) {
            return None;
        }
    }
    Some(Witness {
        issue: row.issue_id,
        row: Candidate {
            id: row.id,
            commit: row.commit,
            ran_at: row.ran_at,
            platform,
            evidence: Some(row.evidence),
            handle: None,
            number: 0,
            passed: false,
            output: String::new(),
        },
        fingerprint,
        errors,
        crates,
    })
}

fn fingerprint_errors(
    fingerprint: &CompileFingerprint,
) -> impl Iterator<Item = CompileErrorRecord> + '_ {
    fingerprint.diagnostics.iter().filter_map(|diagnostic| {
        if !rust_error_code(&diagnostic.code)
            || diagnostic.message.trim().is_empty()
            || diagnostic.sites.is_empty()
        {
            return None;
        }
        Some(CompileErrorRecord {
            code: diagnostic.code.clone(),
            message: diagnostic.message.clone(),
            // The legacy signature sorted its sites without recording their roles.
            primary: Vec::new(),
            secondary: diagnostic
                .sites
                .iter()
                .map(|(file, line, column)| CompileSite {
                    file: file.clone(),
                    line: *line,
                    column: Some(*column),
                    end: None,
                })
                .collect(),
        })
    })
}

fn stored_site(span: &RustcSpan) -> CompileSite {
    CompileSite {
        file: span.file.clone(),
        line: span.line,
        column: None,
        end: None,
    }
}

fn normalize_error(
    mut error: CompileErrorRecord,
    resolve: &impl Fn(&str) -> Option<String>,
) -> Option<CompileErrorRecord> {
    let normalize = |mut site: CompileSite| {
        if site.line == 0 {
            return None;
        }
        site.file = resolve(&site.file)?;
        Some(site)
    };
    error.primary = error
        .primary
        .into_iter()
        .map(normalize)
        .collect::<Option<Vec<_>>>()?;
    error.secondary = error.secondary.into_iter().filter_map(normalize).collect();
    (!error.primary.is_empty() && !error.message.trim().is_empty()).then_some(error)
}

fn same_error(error: &CompileErrorRecord, code: &str, message: &str) -> bool {
    error.code == code
        && error
            .message
            .split_whitespace()
            .eq(message.split_whitespace())
}

fn overlaps(left: &CompileSite, right: &CompileSite) -> bool {
    if left.file != right.file || left.line == 0 || right.line == 0 {
        return false;
    }
    let start = |site: &CompileSite| (site.line, site.column.unwrap_or(0));
    let end = |site: &CompileSite| {
        let after_start = site
            .column
            .map_or((site.line.saturating_add(1), 0), |column| {
                (site.line, column.saturating_add(1))
            });
        site.end
            .filter(|end| *end > start(site))
            .unwrap_or(after_start)
    };
    start(left) < end(right) && start(right) < end(left)
}

fn display_site(
    error: &CompileErrorRecord,
    sites: &[CompileSite],
) -> Option<(String, CompileSite)> {
    sites
        .iter()
        .filter(|site| {
            site.line > 0
                && site.file.len() <= 240
                && site
                    .file
                    .bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'/' | b'_' | b'-' | b'.'))
        })
        .min()
        .map(|site| (error.code.clone(), site.clone()))
}

fn matching_site(witness: &Witness, item: &Item) -> Option<(String, CompileSite)> {
    let exact = witness
        .fingerprint
        .as_ref()
        .filter(|signature| Some(*signature) == item.fingerprint.as_ref());
    if let Some(exact) = exact {
        // Show structured evidence only when it belongs to the exact
        // signature, not an unrelated diagnostic in the observation.
        let legacy = fingerprint_errors(exact).collect::<Vec<_>>();
        if let Some(site) = witness.errors.iter().find_map(|error| {
            error.primary.iter().find_map(|primary| {
                legacy
                    .iter()
                    .any(|old| {
                        same_error(old, &error.code, &error.message)
                            && old.secondary.iter().any(|site| overlaps(primary, site))
                    })
                    .then(|| display_site(error, std::slice::from_ref(primary)))
                    .flatten()
            })
        }) {
            return Some(site);
        }
        return legacy
            .iter()
            .find_map(|error| display_site(error, &error.secondary));
    }
    [true, false].into_iter().find_map(|primary_only| {
        witness.errors.iter().find_map(|error| {
            item.errors
                .iter()
                .filter(|item| same_error(item, &error.code, &error.message))
                .find_map(|item| {
                    let item_sites = item.primary.iter().chain(
                        (!primary_only)
                            .then_some(item.secondary.iter())
                            .into_iter()
                            .flatten(),
                    );
                    let source_sites = error.primary.iter().chain(
                        (!primary_only)
                            .then_some(error.secondary.iter())
                            .into_iter()
                            .flatten(),
                    );
                    source_sites
                        .filter(|site| item_sites.clone().any(|other| overlaps(site, other)))
                        .find_map(|site| display_site(error, std::slice::from_ref(site)))
                })
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    const PATH: &str = "src-tauri/os/cairn-core/src/wakes/checks.rs";
    const COMMAND: &str = "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core";

    fn human(path: &str, column: u32, message: &str, extra: bool) -> String {
        let extra_diagnostic = if extra {
            "error[E0425]: cannot find value\n --> os/cairn-core/src/lib.rs:4:7\n"
        } else {
            ""
        };
        let count = if extra {
            "2 previous errors"
        } else {
            "1 previous error"
        };
        format!("error[E0308]: {message}\n --> {path}:209:{column}\n{extra_diagnostic}error: could not compile \x60cairn-core\x60 (lib) due to {count}\n")
    }

    fn item(platform: &str, output: &str) -> RawItem {
        let (fingerprint, structured) =
            if let Some((fp, errors)) = crate::execution::checks::human_compile_errors(output) {
                (Some(fp), errors)
            } else {
                (None, cargo_json_compile_errors(output).unwrap())
            };
        RawItem {
            platform: platform.into(),
            fingerprint,
            structured,
            packages: BTreeSet::new(),
        }
    }

    #[test]
    fn span_overlap_stays_with_its_own_diagnostic_and_prefers_primary() {
        let site = |file: &str, line, column| CompileSite {
            file: file.into(),
            line,
            column: Some(column),
            end: None,
        };
        let error = |message: &str, primary, secondary| CompileErrorRecord {
            code: "E0308".into(),
            message: message.into(),
            primary: vec![primary],
            secondary: vec![secondary],
        };
        let primary = site(PATH, 209, 83);
        let note = site(
            "src-tauri/os/cairn-core/src/check_in_risk/tests.rs",
            301,
            17,
        );
        let unrelated = site(PATH, 100, 12);
        let recorded = error("mismatched types", primary.clone(), note.clone());
        let witness = Witness {
            issue: "incident".into(),
            row: Candidate {
                id: "row".into(),
                handle: None,
                number: 0,
                commit: String::new(),
                platform: "linux",
                passed: false,
                output: String::new(),
                ran_at: 1,
                evidence: None,
            },
            fingerprint: None,
            errors: vec![recorded],
            crates: BTreeSet::new(),
        };
        let match_errors = |errors| {
            matching_site(
                &witness,
                &Item {
                    platform: "linux".into(),
                    fingerprint: None,
                    errors,
                },
            )
        };
        assert_eq!(
            match_errors(vec![error(
                "mismatched  types",
                primary.clone(),
                note.clone()
            )]),
            Some(("E0308".into(), primary.clone()))
        );
        assert_eq!(
            match_errors(vec![error(
                "mismatched types",
                unrelated.clone(),
                note.clone()
            )]),
            Some(("E0308".into(), note.clone()))
        );
        assert_eq!(
            match_errors(vec![
                error("mismatched types", unrelated.clone(), unrelated.clone()),
                error("a different error", primary.clone(), note.clone()),
            ]),
            None
        );
        let mut adjacent = primary.clone();
        adjacent.column = Some(82);
        adjacent.end = Some((209, 83));
        assert!(!overlaps(&primary, &adjacent));
    }

    #[tokio::test]
    async fn a_filed_break_applies_only_while_the_base_and_default_tip_carry_it() {
        let bin = jj::tests::jj_bin().expect("jj is a required test toolchain");
        let home = tempfile::tempdir().unwrap();
        let root = tempfile::tempdir().unwrap();
        let repo = root.path();
        jj::tests::init_project(repo);
        let git = |args: &[&str]| jj::tests::git_stdout(repo, args);
        let head = || git(&["rev-parse", "HEAD"]).trim().to_string();
        let before = head();
        for (path, content) in [
            (
                "src-tauri/Cargo.toml",
                "[workspace]\nmembers=['os/cairn-core']",
            ),
            (
                "src-tauri/os/cairn-core/Cargo.toml",
                "[package]\nname='cairn-core'\nversion='0.1.0'",
            ),
            ("src-tauri/os/cairn-core/src/lib.rs", "// lib"),
            (PATH, "// broken"),
            (
                "src-tauri/os/cairn-core/src/check_in_risk/tests.rs",
                "// another file",
            ),
        ] {
            let path = repo.join(path);
            std::fs::create_dir_all(path.parent().unwrap()).unwrap();
            std::fs::write(path, content).unwrap();
        }
        git(&["add", "-A"]);
        git(&["commit", "-m", "break"]);
        let broken = head();
        git(&["commit", "--allow-empty", "-m", "unrelated landing"]);
        let later = head();
        std::fs::write(repo.join(PATH), "// repaired").unwrap();
        git(&["commit", "-am", "repair source"]);
        let edited = head();
        let jj = jj::environment(&bin, home.path());
        let repository = jj::coordinate_repository(&jj, home.path(), repo).unwrap();
        let coords = |base: &str, tip: &str| Coordinates {
            jj: jj.clone(),
            repository: repository.clone(),
            head: base.into(),
            base: base.into(),
            tip: tip.into(),
        };
        let db = LocalDb::open_migrated_for_test(home.path().join("advisory.db"))
            .await
            .unwrap();
        db.execute_script(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
                 VALUES('p','w','Project','cairn','/tmp/repo',1,1),('q','w','Other','other','/tmp/q',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
                 VALUES('incident','p',19,'Lane incident','active','active','none',1,1),
                       ('fix','p',20,'Repair','active','active','none',1,1),
                       ('other','q',19,'Other incident','active','active','none',1,1);"
        ).await.unwrap();

        async fn observe(
            db: &LocalDb,
            id: &str,
            commit: &str,
            platform: &str,
            evidence: &str,
            passed: bool,
        ) {
            db.execute(
                "INSERT INTO check_result_observations
                   (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                    exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                    duration_ms,cadence,output_tail,verdict_platform,compile_diagnostic_json)
                 VALUES(?1,'p',?2,'tree','rust-tests',?1,'env',?3,?4,1,1,1,1,1000,5,'main','',?5,?6)",
                cairn_db::turso::params![id,commit,if passed { 0 } else { 101 },
                    if passed {"passed"} else {"failed"},platform,evidence],
            ).await.unwrap();
        }
        let output = human(
            "os/cairn-core/src/wakes/checks.rs",
            83,
            "mismatched types",
            false,
        );
        let failure =
            crate::execution::checks::compile_failure(&output, |path| Some(path.into())).unwrap();
        let failed = serde_json::to_string(&StoredCompileEvidence::Failed {
            fingerprint: Some(failure.fingerprint),
            command: COMMAND.into(),
            cargo_packages: BTreeSet::new(),
            targets: failure.targets,
            diagnostics: Vec::new(),
            diagnostics_omitted: 0,
        })
        .unwrap();
        observe(&db, "broken", &broken, "linux", &failed, false).await;
        db.execute_script(
            "INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,observation_id,
                    author_principal_json,appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
                VALUES('q','foreign','foreign','{}','','broken','{}','{}',1,'other','cairn://p/other/19',1,'c',1),
                      ('p','missing','missing','{}','','gone','{}','{}',1,'incident','cairn://p/cairn/19',1,'c',1);"
        ).await.unwrap();
        assert!(evaluate(&db, "p", &coords(&broken, &later), None, 2000)
            .await
            .is_none());
        assert!(evaluate(&db, "q", &coords(&broken, &later), None, 2000)
            .await
            .is_none());
        db.execute_script(
            "INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,observation_id,
                    author_principal_json,appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
                 VALUES('p','lane','broken','{}','','broken','{}','{}',1,'incident','cairn://p/cairn/19',1,'c',1);"
        ).await.unwrap();

        let bound = coords(&broken, &later);
        let unlinked = evaluate(&db, "p", &bound, None, 2000)
            .await
            .unwrap()
            .launch_line();
        assert!(unlinked.contains("E0308, observed on linux"));
        assert!(!unlinked.contains("Fix"));
        assert!(unlinked.contains(PATH));
        assert!(evaluate(&db, "p", &coords(&before, &later), None, 2000)
            .await
            .is_none());
        assert!(evaluate(&db, "p", &coords(&broken, &edited), None, 2000)
            .await
            .is_none());
        assert!(evaluate(&db, "p", &coords(&edited, &edited), None, 2000)
            .await
            .is_none());

        db.execute_script(
            "INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at)
               VALUES('link','p','incident','fix','{}',1);"
        ).await.unwrap();
        let extra = human(
            "os/cairn-core/src/wakes/checks.rs",
            83,
            "mismatched types",
            true,
        );
        let matched = evaluate(&db, "p", &bound, Some(item("linux", &extra)), 2000)
            .await
            .unwrap()
            .run_line();
        assert_eq!(matched, format!("Matches active main compile incident cairn://p/cairn/19: \x60{PATH}:209\x60 (E0308). Fix: cairn://p/cairn/20."));
        for (platform, different) in [
            ("macos", output.clone()),
            (
                "linux",
                human(
                    "os/cairn-core/src/check_in_risk/tests.rs",
                    83,
                    "mismatched types",
                    false,
                ),
            ),
            ("linux", human(PATH, 81, "mismatched types", false)),
            ("linux", human(PATH, 83, "a different message", false)),
        ] {
            assert!(
                evaluate(&db, "p", &bound, Some(item(platform, &different)), 2000)
                    .await
                    .is_none()
            );
        }
        let json = format!(
            r#"{{"reason":"compiler-message","message":{{"level":"error","code":{{"code":"E0308"}},"message":"mismatched types","spans":[{{"file_name":"{PATH}","line_start":209,"line_end":209,"column_start":83,"column_end":84,"is_primary":true}}]}}}}
{{"reason":"build-finished","success":false}}"#
        );
        assert_eq!(
            evaluate(&db, "p", &bound, Some(item("linux", &json)), 2000)
                .await
                .unwrap()
                .run_line(),
            matched
        );
        assert!(cargo_json_compile_errors(json.lines().next().unwrap()).is_none());

        db.execute_script("UPDATE issues SET status='closed',closed_at=2 WHERE id='fix';")
            .await
            .unwrap();
        assert!(compile_incident_links(&db, "p", "incident")
            .await
            .unwrap()
            .unwrap()
            .fixes
            .is_empty());
        db.execute_script(
            "UPDATE issues SET status='active',closed_at=NULL WHERE id='fix';
             UPDATE main_incident_fixes SET cleared_at=2 WHERE id='link';",
        )
        .await
        .unwrap();
        assert!(compile_incident_links(&db, "p", "incident")
            .await
            .unwrap()
            .unwrap()
            .fixes
            .is_empty());
        db.execute_script(
            "INSERT INTO main_incident_fixes(id,project_id,incident_issue_id,fix_issue_id,stamped_by_json,stamped_at)
               VALUES('new-link','p','incident','fix','{}',3);"
        ).await.unwrap();

        let pass = |command: &str| {
            serde_json::to_string(&StoredCompileEvidence::Passed {
                command: command.into(),
                compiled_crates: BTreeSet::from(["cairn-core".into()]),
            })
            .unwrap()
        };
        observe(&db, "other-platform", &later, "macos", &pass(COMMAND), true).await;
        observe(
            &db,
            "other-target",
            &later,
            "linux",
            &pass("cargo test --doc"),
            true,
        )
        .await;
        assert!(evaluate(&db, "p", &bound, None, 2000).await.is_some());

        db.execute(
            "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,
                status,merged_commit,opened_at,updated_at)
                VALUES('old-mr','job-not-retained','p','fix','Original work','a-branch','main','merged',?1,1,1)",
            (broken.clone(),),
        ).await.unwrap();
        assert!(evaluate(&db, "p", &bound, None, 2000).await.is_some());

        db.execute(
            "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,
                status,merged_commit,opened_at,updated_at)
                VALUES('mr','new-job-not-retained','p','fix','Repair','a-branch','main','merged',?1,2,2)",
            (later.clone(),),
        ).await.unwrap();
        assert!(evaluate(&db, "p", &bound, None, 2000).await.is_none());
        assert!(evaluate(&db, "p", &coords(&broken, &broken), None, 2000)
            .await
            .is_some());
        db.execute_script("UPDATE main_incident_fixes SET cleared_at=4 WHERE id='new-link';")
            .await
            .unwrap();
        observe(&db, "covering-pass", &later, "linux", &pass(COMMAND), true).await;
        assert!(evaluate(&db, "p", &bound, None, 2000).await.is_none());
        assert!(evaluate(&db, "p", &coords(&broken, &broken), None, 2000)
            .await
            .is_some());

        db.execute_script("UPDATE issues SET status='closed',closed_at=2 WHERE id='incident';")
            .await
            .unwrap();
        assert!(evaluate(&db, "p", &coords(&broken, &broken), None, 2000)
            .await
            .is_none());

        db.execute_script(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('reopened','p',21,'Lane incident recurred','active','active','none',3,3);
             INSERT INTO main_incident_evidence(project_id,fingerprint,event_key,draft_json,body,observation_id,
                    author_principal_json,appearance_snapshot_json,created_at,issue_id,issue_uri,generation,comment_id,filed_at)
               SELECT 'p','lane','reopened','{}','',
                    'cairn://p/cairn/check-observations/' || COALESCE(number,public_handle,id),
                    '{}','{}',3,'reopened','cairn://p/cairn/21',2,'c',3
                 FROM check_result_observations WHERE id='broken';"
        ).await.unwrap();
        assert_eq!(
            evaluate(&db, "p", &coords(&broken, &broken), None, 2000)
                .await
                .unwrap()
                .incident_uri,
            "cairn://p/cairn/21",
        );
    }
}
