use super::*;

pub const CONTRACT_MEMO_LIMIT: usize = 256;

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct RangeKey {
    pub logical_repository: std::path::PathBuf,
    pub head: String,
    pub base: Option<String>,
    pub governing_revision: ConfigRevision,
    pub expected_toolchain: String,
}

#[derive(Debug)]
#[doc(hidden)]
pub struct RangeKeys {
    #[doc(hidden)]
    pub tree_hash: Option<String>,
    #[doc(hidden)]
    pub input_hashes: HashMap<String, String>,
    pub whole_suite_hashes: HashMap<String, String>,
    pub earlier_builds: Vec<BuildInputHashes>,
    pub applicable_names: Option<HashSet<String>>,
    pub runner_refusal: Option<String>,
    pub base_lint: Option<crate::lint_baseline::ReaderBaseKeys>,
    pub changed_paths: Option<Arc<BTreeSet<String>>>,
}

#[derive(Default)]
pub struct RangeMemo(pub Mutex<HashMap<RangeKey, Arc<RangeKeys>>>);

impl RangeMemo {
    pub fn get(&self, key: &RangeKey) -> Option<Arc<RangeKeys>> {
        self.0.lock().ok()?.get(key).cloned()
    }

    pub fn remember(&self, key: RangeKey, keys: Arc<RangeKeys>) {
        if let Ok(mut memo) = self.0.lock() {
            if memo.len() >= CONTRACT_MEMO_LIMIT {
                log::info!("node check range memo cleared entries={}", memo.len());
                memo.clear();
            }
            memo.insert(key, keys);
        }
    }
}

pub struct CommitSources<'a> {
    pub reader: &'a cairn_core_base::jj::ObjectReader,
    pub head: &'a str,
    pub read: std::cell::RefCell<HashMap<String, Option<String>>>,
}

impl cairn_cfg_gates::ReadSource for CommitSources<'_> {
    fn read(&self, path: &str) -> Option<String> {
        if let Some(source) = self.read.borrow().get(path) {
            return source.clone();
        }
        let source = self
            .reader
            .read_commit_file(self.head, path)
            .ok()
            .flatten()
            .and_then(|bytes| String::from_utf8(bytes).ok());
        self.read
            .borrow_mut()
            .insert(path.to_string(), source.clone());
        source
    }
}

pub fn timed<T>(
    phases: &mut Vec<(&'static str, Duration)>,
    phase: &'static str,
    step: impl FnOnce() -> T,
) -> T {
    let started = Instant::now();
    let value = step();
    phases.push((phase, started.elapsed()));
    value
}

#[derive(Clone, Copy)]
pub struct RangeSource<'a> {
    pub jj: &'a cairn_core_base::jj::JjEnv,
    pub repository: &'a Path,
    pub project_root: &'a Path,
    pub head: &'a str,
    pub base: Option<&'a str>,
    pub contract: &'a CommitChecksContract,
    pub db: &'a Arc<LocalDb>,
    pub project_id: &'a str,
    pub in_tree_contract: InTreeContract,
}

pub struct DerivedRange {
    pub keys: RangeKeys,
    pub complete: bool,
}

pub fn derive_range_keys(
    source: RangeSource<'_>,
    phases: &mut Vec<(&'static str, Duration)>,
) -> DerivedRange {
    let RangeSource {
        jj,
        repository,
        project_root,
        head,
        base,
        contract,
        db,
        project_id,
        in_tree_contract,
    } = source;
    let checks = &contract.contract.checks;
    let extra_inputs = &contract.contract.extra_inputs;
    let workspace = contract.workspace_policy.is_some();
    let needs_entries = workspace || any_check_declares_inputs(checks.values());
    let entries = timed(phases, "blocking.tree_entries", || {
        needs_entries
            .then(|| cairn_core_base::jj::tree_entries(jj, repository, head).ok())
            .flatten()
    });
    let tree_blobs = TreeBlobs { jj, repository };
    let blobs = crate::inputs::WitnessedBlobs::new(&tree_blobs);
    let snapshot = TreeSnapshot::new(entries.as_deref(), &blobs);
    let runner_refusal = timed(phases, "blocking.runner_support", || {
        workspace
            .then(|| {
                checks.keys().next().and_then(|name| {
                    crate::inputs::workspace_runner_support(&snapshot)
                        .err()
                        .map(|error| format!("Workspace check {name:?} cannot run here: {error}"))
                })
            })
            .flatten()
    });
    let inputs = timed(phases, "blocking.resolve_inputs", || {
        ResolvedInputs::resolve(checks, extra_inputs, &snapshot)
    });
    let head_tree = timed(phases, "blocking.head_tree", || {
        logical_tree_hash(jj, repository, head).ok()
    });
    let changed = timed(phases, "blocking.changed_files", || {
        base.and_then(|base| {
            logical_changed_files(jj, repository, base, head)
                .inspect_err(|error| {
                    log::debug!(
                        "check status: changed files of {base}..{head} unreadable: {error}"
                    );
                })
                .ok()
        })
    });
    let needs_base_entries = checks
        .keys()
        .any(|name| crate::check_identity::needs_executor_base_content(name));
    let base_entries = timed(phases, "blocking.base_entries", || {
        base.and_then(|base| {
            crate::run::content::key_base_entries(
                checks,
                jj,
                repository,
                base,
                head,
                changed.as_deref().unwrap_or(&[]),
            )
        })
    });
    let lint = timed(phases, "blocking.lint_baseline", || {
        use crate::lint_baseline::{lint_baseline_keys, BaselineGoverning, LintBaselineSource};
        let governing = BaselineGoverning::sealed(
            &contract.governing_revision,
            checks,
            extra_inputs,
            contract.workspace_policy.as_ref(),
        );
        let source = LintBaselineSource {
            governing: &governing,
            jj,
            object_repository: project_root,
            repository,
            base: base?,
            head,
            base_label: None,
        };
        lint_baseline_keys(
            &source,
            project_id,
            checks.keys().map(String::as_str),
            || in_tree_contract(&source, db, project_id),
        )
    });
    let lint_complete = lint.as_ref().is_none_or(|keys| keys.complete);
    let basis = match changed.as_deref() {
        Some(changed) => ChangeBasis::Against {
            changed,
            base_entries: base_entries.as_deref(),
            base_findings: lint.as_ref().map(|keys| keys.unread()),
        },
        None => ChangeBasis::Unknown,
    };
    let mut executed_checks = std::borrow::Cow::Borrowed(checks);
    let mut template_checks = HashMap::new();
    if let Some(changed) = changed.as_deref() {
        let toolchain = crate::check_identity::expected_planning_toolchain(checks, project_root);
        for plan in plan_checks(checks, &inputs, changed, &toolchain) {
            let check = &checks[&plan.name];
            let command = crate::selection::related_check_command(check, Some(&plan)).to_string();
            if command != check.command {
                executed_checks
                    .to_mut()
                    .get_mut(&plan.name)
                    .expect("plan retains its check")
                    .command = command;
                template_checks.insert(plan.name, check.clone());
            }
        }
    }
    let hashes_of = |checks_as_keyed: &HashMap<String, CheckCommand>, semantics: &str| {
        let (Some(tree_hash), None) = (&head_tree, &runner_refusal) else {
            return HashMap::new();
        };
        let mut input_hashes = check_input_hashes_under_semantics(
            checks_as_keyed,
            &inputs,
            entries.as_deref(),
            tree_hash,
            basis,
            semantics,
        );
        if let Some(policy) = &contract.workspace_policy {
            for (name, hash) in &mut input_hashes {
                *hash = crate::check_identity::workspace_input_hash(
                    hash,
                    &checks[name],
                    policy,
                    extra_inputs,
                );
            }
        }
        input_hashes
    };
    let hashes_under = |semantics: &str| hashes_of(&executed_checks, semantics);
    let template_keys = |build: &str| {
        (!template_checks.is_empty()).then(|| BuildInputHashes {
            build: build.to_string(),
            input_hashes: hashes_of(&template_checks, build),
        })
    };
    let input_hashes = timed(phases, "blocking.input_hashes", || {
        hashes_under(cairn_checkenv::check_semantics_identity())
    });
    let whole_suite_hashes = timed(phases, "blocking.whole_suite_hashes", || {
        let (Some(tree_hash), None) = (&head_tree, &runner_refusal) else {
            return HashMap::new();
        };
        let mut hashes =
            whole_suite_input_hashes(checks, &inputs, entries.as_deref(), tree_hash, basis);
        if let Some(policy) = &contract.workspace_policy {
            for (name, hash) in &mut hashes {
                *hash = crate::check_identity::workspace_input_hash(
                    hash,
                    &checks[name],
                    policy,
                    extra_inputs,
                );
            }
        }
        hashes
    });
    let earlier_builds = timed(phases, "blocking.earlier_builds", || {
        match (&head_tree, &runner_refusal) {
            (Some(tree_hash), None) => {
                earlier_semantics_keys(db, project_id, tree_hash, head, hashes_under)
                    .map(|earlier| {
                        template_keys(cairn_checkenv::check_semantics_identity())
                            .into_iter()
                            .chain(earlier.into_iter().flat_map(|keys| {
                                let template = template_keys(&keys.build);
                                std::iter::once(keys).chain(template)
                            }))
                            .collect()
                    })
                    .inspect_err(|error| log::debug!("check status: {error}"))
                    .ok()
            }
            _ => Some(Vec::new()),
        }
    });
    let earlier_builds_read = earlier_builds.is_some();
    let applicable_names = timed(phases, "blocking.applicable", || {
        changed.as_ref().map(|changed| {
            applicable_check_names(checks, &inputs, changed, project_root, workspace, false)
        })
    });
    let complete = head_tree.is_some()
        && (base.is_none() || changed.is_some())
        && (!needs_entries || entries.is_some())
        && !(needs_base_entries && base.is_some() && base_entries.is_none())
        && lint_complete
        && earlier_builds_read
        && !blobs.any_failed();
    DerivedRange {
        keys: RangeKeys {
            tree_hash: head_tree,
            input_hashes,
            whole_suite_hashes,
            earlier_builds: earlier_builds.unwrap_or_default(),
            applicable_names,
            runner_refusal,
            base_lint: lint
                .as_ref()
                .map(|keys| crate::lint_baseline::reader_base_keys(keys.unread())),
            changed_paths: changed.as_ref().map(|changed| {
                Arc::new(changed.iter().map(|change| change.path.clone()).collect())
            }),
        },
        complete,
    }
}

#[doc(hidden)]
pub fn earlier_semantics_keys(
    db: &Arc<LocalDb>,
    project_id: &str,
    tree_hash: &str,
    commit_sha: &str,
    hashes_under: impl Fn(&str) -> HashMap<String, String>,
) -> Result<Vec<BuildInputHashes>, String> {
    Ok(
        crate::cache::earlier_semantics_at_tree(db.clone(), project_id, tree_hash, commit_sha)?
            .into_iter()
            .map(|build| BuildInputHashes {
                input_hashes: hashes_under(&build),
                build,
            })
            .collect(),
    )
}

#[doc(hidden)]
pub fn current_verdict_rows(
    db: Arc<LocalDb>,
    project_id: &str,
    checks: &HashMap<String, CheckCommand>,
    head: Option<HeadVerdictKeys<'_>>,
    whole_suite: &HashMap<String, String>,
) -> Vec<LaneRow> {
    let Some(head) = head else {
        return Vec::new();
    };
    head_verdicts(db, project_id, checks, head, whole_suite)
        .map(|rows| attribute_reuse(rows, head.tree_hash))
        .unwrap_or_default()
}

#[doc(hidden)]
pub fn rows_by_name(rows: Vec<LaneRow>) -> HashMap<String, LaneRow> {
    rows.into_iter()
        .map(|lane| (lane.row.check_name.clone(), lane))
        .collect()
}

#[doc(hidden)]
pub fn attribute_reuse(mut rows: Vec<LaneRow>, head_tree_hash: &str) -> Vec<LaneRow> {
    for lane in &mut rows {
        if lane.row.tree_hash != head_tree_hash {
            lane.row.cached = Some(true);
        }
    }
    rows
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub async fn project_compile_holds(
    db: &LocalDb,
    job: &str,
    head: &str,
    statuses: &mut [NodeCheckStatus],
) {
    use crate::compile_hold::hold_line;
    use crate::compile_hold_store as store;
    let Ok(held) = store::held_for_head(db, job, head).await else {
        return;
    };
    for record in held {
        let Some(status) = statuses
            .iter_mut()
            .find(|status| status.when == "review" && status.name == record.key.check_name)
        else {
            continue;
        };
        if status.state == NodeCheckState::Running
            || status.failure_kind.as_deref()
                == Some(CheckFailureKind::UnknownExecutorName.as_str())
            || (matches!(
                status.state,
                NodeCheckState::Passed | NodeCheckState::Failed
            ) && status.cached != Some(true)
                && status
                    .ran_at
                    .zip(record.held_at_ms)
                    .is_some_and(|(ran, held)| ran >= held))
        {
            continue;
        }
        let Some(line) = hold_line(&record) else {
            continue;
        };
        status.state = NodeCheckState::Unverified;
        status.failure_kind = Some(CheckFailureKind::BaseCompileHeld.as_str().into());
        status.notice = Some(line);
        status.observation_id = None;
        status.citation = None;
        status.cached = None;
        status.request_id = None;
        status.progress = None;
        status.duration_ms = None;
        status.ran_at = None;
        status.passed = None;
        status.failed = None;
        status.skipped = None;
        status.deferred = None;
        status.parser = None;
        status.complete = None;
        status.selection = None;
        status.suite_failures = None;
        status.failure_names.clear();
        status.plan_audit_note = None;
        status.output_tail = None;
        status.suppressed_after = None;
        status.executor = None;
        status.declared_unverified = None;
        status.unverified_reason = None;
        status.base_attribution = None;
        status.evidence = None;
    }
}
