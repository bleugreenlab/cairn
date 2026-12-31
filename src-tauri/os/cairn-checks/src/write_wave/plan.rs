use super::*;

pub fn write_check_planning_infrastructure_failure(error: &str) -> String {
    format!(
        "Write-check planning infrastructure failure: could not build authoritative executor base-content bundle: {error}"
    )
}

fn baseline_range_command(
    latest: &CheckResultCacheEntry,
    base: &str,
    check: &CheckCommand,
    baseline_inputs: &ResolvedInputs,
    tree: &TreeBlobs<'_>,
) -> Option<String> {
    use crate::selection::{related_check_command, whole_suite_command};
    if whole_suite_command(check).ok()? == check.command {
        return None;
    }
    let commit = latest.governing_revision.as_ref()?.in_tree_commit()?;
    let changed = logical_changed_files(tree.jj, tree.repository, base, commit)
        .inspect_err(|error| {
            log::warn!(
                "when:write checks: the range {base}..{commit} that {}'s baseline was keyed on is \
                 unreadable: {error}; using cumulative selection",
                latest.check_name
            )
        })
        .ok()?;
    let plan = replan_one_check(&latest.check_name, check, baseline_inputs, &changed, "");
    Some(related_check_command(check, plan.as_ref()).to_string())
}

#[allow(clippy::too_many_arguments)]
fn selected_changed_files_for_miss(
    latest: Option<&CheckResultCacheEntry>,
    current_entries: Option<&[(String, String)]>,
    base: &str,
    check: &CheckCommand,
    extra_inputs: &HashMap<String, Vec<String>>,
    selector: &InputSelector,
    cumulative: &[GraphFileChange],
    tree: &TreeBlobs<'_>,
) -> Vec<GraphFileChange> {
    let (jj, repo_root) = (tree.jj, tree.repository);
    let Some(latest) = latest.filter(|row| row.passed) else {
        return cumulative.to_vec();
    };
    let Some(current_entries) = current_entries else {
        return cumulative.to_vec();
    };
    let baseline_entries = match tree_entries(jj, repo_root, &latest.tree_hash) {
        Ok(entries) => entries,
        Err(e) => {
            log::warn!(
                "when:write checks: failed to read cached baseline tree {} for {}: {e}; \
                 using cumulative selection",
                latest.tree_hash,
                latest.check_name
            );
            return cumulative.to_vec();
        }
    };
    let baseline_snapshot = TreeSnapshot::new(Some(&baseline_entries), tree);
    let baseline_inputs = ResolvedInputs::resolve(
        &HashMap::from([(latest.check_name.clone(), check.clone())]),
        extra_inputs,
        &baseline_snapshot,
    );
    let baseline_command = baseline_range_command(latest, base, check, &baseline_inputs, tree);
    baseline_delta_changed_files(
        Some(latest),
        Some(&baseline_entries),
        Some(current_entries),
        check,
        baseline_command.as_deref(),
        baseline_inputs.for_check(&latest.check_name),
        selector,
        &check_platform_identity(),
        check_toolchain_identity(),
        cumulative,
    )
}

pub fn delta_patch_excerpt(
    repo: &Path,
    delta: &cairn_common::executor_protocol::MutationDelta,
) -> String {
    cairn_common::git_command::git()
        .args(["diff", "--binary", &delta.base_commit, &delta.delta_commit])
        .current_dir(repo)
        .output()
        .ok()
        .map(|output| {
            String::from_utf8_lossy(&output.stdout)
                .chars()
                .take(4_000)
                .collect()
        })
        .unwrap_or_else(|| "(delta patch unavailable)".into())
}

#[doc(hidden)]
pub fn fix_is_attributed_to_declared_fixers(paths: &[String], fixers: &[&InputSelector]) -> bool {
    !fixers.is_empty()
        && paths
            .iter()
            .all(|path| fixers.iter().any(|fixer| fixer.matches(path)))
}

#[doc(hidden)]
pub fn verdict_survives_fix(
    fix_landed_on_tested_base: bool,
    produced_fold: bool,
    fix_attributed: bool,
    key_before: &str,
    key_after: &str,
    base_relative: bool,
) -> bool {
    key_before == key_after
        || (!base_relative && fix_landed_on_tested_base && fix_attributed && produced_fold)
}

#[doc(hidden)]
pub struct WriteWavePlanning {
    pub jj: JjEnv,
    pub repository: PathBuf,
    pub object_repository: PathBuf,
    pub head: String,
    pub base: String,
    pub contract: ChecksContract,
    pub governing_revision: ConfigRevision,
    pub workspace_policy: Option<cairn_config::project_settings::ExecutionProjectPolicy>,
    pub db: Arc<LocalDb>,
    pub project_id: String,
    pub job_id: String,
}

#[derive(Clone, serde::Serialize, serde::Deserialize)]
#[doc(hidden)]
pub struct PlannedWriteWave {
    pub keyed: Vec<(CheckPlan, String)>,
    pub tree_hash: String,
    pub sealed_commit: String,
    #[serde(default)]
    pub governing_revision: Option<ConfigRevision>,
    #[serde(skip)]
    pub transport: ContentTransport,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transport_ref: Option<String>,
}

struct RangeKeying<'a> {
    inputs: &'a ResolvedInputs,
    entries: Option<&'a [(String, String)]>,
    tree_hash: &'a str,
    basis: ChangeBasis<'a>,
    workspace_policy: Option<&'a cairn_config::project_settings::ExecutionProjectPolicy>,
    extra_inputs: &'a HashMap<String, Vec<String>>,
}

impl RangeKeying<'_> {
    // WHY: The wave may run a narrower baseline delta, but its verdict answers for the whole branch range.
    fn key(&self, name: &str, check: &CheckCommand, range_plan: Option<&CheckPlan>) -> String {
        let key = crate::check_identity::check_result_key_for_executed_command(
            check,
            crate::selection::related_check_command(check, range_plan),
            self.inputs.for_check(name),
            self.entries,
            self.tree_hash,
            &check_platform_identity(),
            check_toolchain_identity(),
            CheckChange {
                name,
                basis: self.basis,
            },
        );
        match self.workspace_policy {
            Some(policy) => {
                crate::check_identity::workspace_input_hash(&key, check, policy, self.extra_inputs)
            }
            None => key,
        }
    }
}

// WHY: VCS inspection and cache reads block on subprocesses and joined threads; async callers must offload planning.
#[doc(hidden)]
pub fn plan_write_wave(
    planning: WriteWavePlanning,
    in_tree_contract: InTreeContract,
) -> Option<Result<PlannedWriteWave, String>> {
    let WriteWavePlanning {
        jj,
        repository,
        object_repository,
        head,
        base,
        contract:
            ChecksContract {
                checks,
                extra_inputs,
                ..
            },
        governing_revision,
        db,
        project_id,
        job_id,
        workspace_policy,
    } = planning;
    let changed = logical_changed_files(&jj, &repository, &base, &head)
        .inspect_err(|error| {
            log::warn!(
                "write-cadence checks: changed files of {base}..{head} unreadable; nothing \
                 planned: {error}"
            );
        })
        .ok()?;
    if changed.is_empty() && workspace_policy.is_none() {
        return None;
    }
    let entries = if workspace_policy.is_some() || any_check_declares_inputs(checks.values()) {
        tree_entries(&jj, &repository, &head).ok()
    } else {
        None
    };
    let blobs = TreeBlobs {
        jj: &jj,
        repository: &repository,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    // WHY: Probe toolchains in the checkout so rustup sees its pin; read VCS objects from the coordinate store.
    let expected_toolchain =
        crate::check_identity::expected_planning_toolchain(&checks, &object_repository);
    let plans = if workspace_policy.is_some() {
        let mut plans = plan_checks(&checks, &inputs, &changed, &expected_toolchain);
        crate::selection::consider_workspace_inputs(&mut plans);
        plans
            .into_iter()
            .filter(|plan| {
                checks
                    .get(&plan.name)
                    .is_some_and(|check| check.when == CheckWhen::Write)
            })
            .collect()
    } else {
        applicable_write_checks(&checks, &inputs, &changed, &expected_toolchain)
    };
    if plans.is_empty() {
        return None;
    }
    if workspace_policy.is_some() {
        if let Err(error) = crate::inputs::workspace_runner_support(&snapshot) {
            return Some(Err(error));
        }
    }
    let tree_hash = logical_tree_hash(&jj, &repository, &head).ok()?;
    let governing = crate::lint_baseline::BaselineGoverning::sealed(
        &governing_revision,
        &checks,
        &extra_inputs,
        workspace_policy.as_ref(),
    );
    let wave_change = WaveChange {
        governing: &governing,
        jj: &jj,
        repository: &repository,
        object_repository: &object_repository,
        base: &base,
        head: &head,
        changed: &changed,
    };
    let planned: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    let base_findings = wave_base_findings(
        &wave_change,
        &planned,
        db.clone(),
        &project_id,
        in_tree_contract,
    );
    let transport = match write_wave_transport(&wave_change, &planned, base_findings.as_ref()) {
        Ok(transport) => transport,
        Err(error) => return Some(Err(error)),
    };
    let base_entries = key_base_entries(&checks, &jj, &repository, &base, &head, &changed);
    let basis = ChangeBasis::Against {
        changed: &changed,
        base_entries: base_entries.as_deref(),
        base_findings: base_findings.as_ref(),
    };
    let baseline_by_check: HashMap<String, CheckResultCacheEntry> =
        list_latest_passing_check_results_for_job(db.clone(), &job_id)
            .unwrap_or_default()
            .into_iter()
            .map(|row| (row.check_name.clone(), row))
            .collect();
    let keying = RangeKeying {
        inputs: &inputs,
        entries: entries.as_deref(),
        tree_hash: &tree_hash,
        basis,
        workspace_policy: workspace_policy.as_ref(),
        extra_inputs: &extra_inputs,
    };
    let keyed: Vec<(CheckPlan, String)> = plans
        .into_iter()
        .map(|plan| {
            let check = checks
                .get(&plan.name)
                .expect("planned check must retain its configured definition");
            let selector = inputs.for_check(&plan.name);
            let input_hash = keying.key(&plan.name, check, Some(&plan));
            let should_reselect =
                get_check_result(db.clone(), &project_id, &plan.name, &input_hash)
                    .ok()
                    .flatten()
                    .is_none();
            let mut selected_plan = if should_reselect {
                let selected_changed = selected_changed_files_for_miss(
                    baseline_by_check.get(&plan.name),
                    entries.as_deref(),
                    &base,
                    check,
                    &extra_inputs,
                    selector,
                    &changed,
                    &blobs,
                );
                replan_one_check(
                    &plan.name,
                    check,
                    &inputs,
                    &selected_changed,
                    &expected_toolchain,
                )
                .unwrap_or(plan)
            } else {
                plan
            };
            if let Some(policy) = &workspace_policy {
                selected_plan.workspace_inputs_reusable =
                    crate::check_identity::workspace_inputs_reusable(policy);
            }
            (selected_plan, input_hash)
        })
        .collect();
    Some(Ok(PlannedWriteWave {
        keyed,
        tree_hash,
        sealed_commit: head,
        governing_revision: None,
        transport,
        transport_ref: None,
    }))
}

pub struct WaveChange<'a> {
    pub governing: &'a crate::lint_baseline::BaselineGoverning,
    pub jj: &'a JjEnv,
    pub repository: &'a Path,
    pub object_repository: &'a Path,
    pub base: &'a str,
    pub head: &'a str,
    pub changed: &'a [GraphFileChange],
}

pub fn wave_base_findings(
    change: &WaveChange<'_>,
    planned: &[&str],
    db: Arc<LocalDb>,
    project_id: &str,
    in_tree_contract: InTreeContract,
) -> Option<crate::lint_baseline::LintBaselines> {
    let source = crate::lint_baseline::LintBaselineSource {
        governing: change.governing,
        jj: change.jj,
        object_repository: change.object_repository,
        repository: change.repository,
        base: change.base,
        head: change.head,
        base_label: None,
    };
    crate::lint_baseline::lint_baseline_for(
        &source,
        db.clone(),
        project_id,
        planned.iter().copied(),
        || in_tree_contract(&source, &db, project_id),
    )
}

pub fn write_wave_transport(
    change: &WaveChange<'_>,
    planned: &[&str],
    base_findings: Option<&crate::lint_baseline::LintBaselines>,
) -> Result<ContentTransport, String> {
    let base_content = if planned.iter().any(|name| needs_executor_base_content(name)) {
        Some(executor_base_content_bundle(
            change.jj,
            change.repository,
            change.base,
            change.head,
            change.changed,
        )?)
    } else {
        None
    };
    let mut transport = check_transport(change.changed, base_content);
    transport.extend(base_findings.map(crate::lint_baseline::lint_baseline_env));
    Ok(transport)
}

pub struct FixedWave {
    pub keyed: Vec<(CheckPlan, String)>,
    pub tree_hash: String,
    pub invalidated: Vec<usize>,
    pub transport: ContentTransport,
}

pub type Replan = (
    Vec<(CheckPlan, String)>,
    Vec<usize>,
    String,
    ContentTransport,
);

#[doc(hidden)]
pub struct FixReplanning {
    pub jj: JjEnv,
    pub repository: PathBuf,
    pub object_repository: PathBuf,
    pub base: String,
    pub head: String,
    pub checks: HashMap<String, CheckCommand>,
    pub extra_inputs: HashMap<String, Vec<String>>,
    pub governing_revision: ConfigRevision,
    pub workspace_policy: Option<cairn_config::project_settings::ExecutionProjectPolicy>,
    pub plans: Vec<CheckPlan>,
    pub keys_before: Vec<String>,
    pub folded_by: usize,
    pub fixed_paths: Vec<String>,
    pub fix_landed_on_tested_base: bool,
    pub db: Arc<LocalDb>,
    pub project_id: String,
}

// WHY: VCS inspection and store reads block, so re-planning also runs off the async workers.
#[doc(hidden)]
pub fn replan_onto_fix(
    planning: FixReplanning,
    in_tree_contract: InTreeContract,
) -> Result<Replan, String> {
    let FixReplanning {
        jj,
        repository,
        object_repository,
        base,
        head,
        checks,
        extra_inputs,
        governing_revision,
        workspace_policy,
        plans,
        keys_before,
        folded_by,
        fixed_paths,
        fix_landed_on_tested_base,
        db,
        project_id,
    } = planning;
    let tree_hash = logical_tree_hash(&jj, &repository, &head)?;
    let entries = if workspace_policy.is_some() || any_check_declares_inputs(checks.values()) {
        tree_entries(&jj, &repository, &head).ok()
    } else {
        None
    };
    let blobs = TreeBlobs {
        jj: &jj,
        repository: &repository,
    };
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let inputs = ResolvedInputs::resolve(&checks, &extra_inputs, &snapshot);
    let expected_toolchain =
        crate::check_identity::expected_planning_toolchain(&checks, &object_repository);
    if workspace_policy.is_some() && !plans.is_empty() {
        crate::inputs::workspace_runner_support(&snapshot)?;
    }

    let attributed = fix_is_attributed_to_declared_fixers(
        &fixed_paths,
        &[inputs.for_check(&plans[folded_by].name)],
    );
    let changed = logical_changed_files(&jj, &repository, &base, &head)
        .map_err(|error| format!("the changed files of {base}..{head} are unreadable: {error}"))?;
    let planned: Vec<&str> = plans.iter().map(|plan| plan.name.as_str()).collect();
    let governing = crate::lint_baseline::BaselineGoverning::sealed(
        &governing_revision,
        &checks,
        &extra_inputs,
        workspace_policy.as_ref(),
    );
    let wave_change = WaveChange {
        governing: &governing,
        jj: &jj,
        repository: &repository,
        object_repository: &object_repository,
        base: &base,
        head: &head,
        changed: &changed,
    };
    let base_findings =
        wave_base_findings(&wave_change, &planned, db, &project_id, in_tree_contract);
    let transport = write_wave_transport(&wave_change, &planned, base_findings.as_ref())?;
    let base_entries = key_base_entries(&checks, &jj, &repository, &base, &head, &changed);
    let basis = ChangeBasis::Against {
        changed: &changed,
        base_entries: base_entries.as_deref(),
        base_findings: base_findings.as_ref(),
    };
    let keying = RangeKeying {
        inputs: &inputs,
        entries: entries.as_deref(),
        tree_hash: &tree_hash,
        basis,
        workspace_policy: workspace_policy.as_ref(),
        extra_inputs: &extra_inputs,
    };
    let mut rekeyed = Vec::with_capacity(plans.len());
    let mut invalidated = Vec::new();
    for (index, plan) in plans.into_iter().enumerate() {
        let check = checks
            .get(&plan.name)
            .expect("planned check must retain its configured definition");
        let range_plan =
            replan_one_check(&plan.name, check, &inputs, &changed, &expected_toolchain);
        let key_after = keying.key(&plan.name, check, range_plan.as_ref());
        if verdict_survives_fix(
            fix_landed_on_tested_base,
            index == folded_by,
            attributed,
            &keys_before[index],
            &key_after,
            is_base_relative(&plan.name, check)
                || crate::lint_baseline::subtracts_base_findings(&plan.name),
        ) {
            rekeyed.push((plan, key_after));
            continue;
        }
        let mut replanned = range_plan.unwrap_or(plan);
        if let Some(policy) = &workspace_policy {
            replanned.workspace_inputs_reusable =
                crate::check_identity::workspace_inputs_reusable(policy);
        }
        invalidated.push(index);
        rekeyed.push((replanned, key_after));
    }
    Ok((rekeyed, invalidated, tree_hash, transport))
}
