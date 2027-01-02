use super::*;

#[derive(Debug, Clone, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ManualCheckCacheContext {
    pub project_id: String,
    pub project_key: String,
    pub job_id: String,
    pub commit_sha: String,
    pub tree_hash: String,
    pub input_hash: String,
    pub cacheable: bool,
    pub entry: Option<crate::cache::CheckResultCacheEntry>,
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
#[doc(hidden)]
pub struct RelatedSelection {
    pub files: usize,
    pub base: String,
}

impl RelatedSelection {
    #[doc(hidden)]
    pub fn label(&self, parsed: Option<&ParsedCheckResult>) -> String {
        let base: String = self.base.chars().take(12).collect();
        let files = match self.files {
            1 => "1 changed file".to_string(),
            n => format!("{n} changed files"),
        };
        let scope = format!("related selection from {files} since {base}");
        match parsed {
            Some(parsed) if parsed.selection == "full" => format!(
                "{scope}, widened by its planner to every test ({} ran)",
                parsed.tests_run()
            ),
            Some(parsed) => format!("{scope}: {} ran, not the whole suite", parsed.tests_run()),
            None => format!("{scope}, not the whole suite"),
        }
    }
}

#[derive(Clone)]
#[doc(hidden)]
pub struct BaseRelativeChange {
    pub jj: JjEnv,
    pub repository: PathBuf,
    pub base: String,
    pub head: String,
    pub target: String,
    pub changed: Vec<GraphFileChange>,
    pub base_entries: Option<Vec<(String, Option<String>)>>,
    pub base_findings: Option<crate::lint_baseline::LintBaselines>,
}

impl std::fmt::Debug for BaseRelativeChange {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("BaseRelativeChange")
            .field("repository", &self.repository)
            .field("base", &self.base)
            .field("head", &self.head)
            .field("target", &self.target)
            .field("changed", &self.changed.len())
            .finish_non_exhaustive()
    }
}

impl BaseRelativeChange {
    #[doc(hidden)]
    pub fn basis(&self) -> ChangeBasis<'_> {
        ChangeBasis::Against {
            changed: &self.changed,
            base_entries: self.base_entries.as_deref(),
            base_findings: self.base_findings.as_ref(),
        }
    }
}

#[doc(hidden)]
pub fn base_relative_transport_for(
    change: &BaseRelativeChange,
    check_name: &str,
) -> Result<ContentTransport, String> {
    let BaseRelativeChange {
        jj,
        repository,
        base,
        head,
        changed,
        base_findings,
        ..
    } = change;
    let base_content = needs_executor_base_content(check_name)
        .then(|| executor_base_content_bundle(jj, repository, base, head, changed))
        .transpose()
        .map_err(|error| format!("executor protocol base content from {base}: {error}"))?;
    let mut transport = check_transport(changed, base_content);
    transport.extend(
        base_findings
            .as_ref()
            .map(crate::lint_baseline::lint_baseline_env),
    );
    Ok(transport)
}

#[allow(clippy::too_many_arguments)]
#[doc(hidden)]
pub fn manual_check_batch_item(
    check_name: &str,
    input_hash: &str,
    check: &CheckCommand,
    placement: &crate::check_placement::EffectiveCheckPlacement,
    plan: &CheckPlan,
    timeout_ms: u64,
    infra_scopes: InfraScopes,
    transport: ContentTransport,
) -> PlannedCheckBatchItem {
    PlannedCheckBatchItem {
        explicit_executor_name: None,
        sealed_workspace_check: None,
        recording_plan: None,
        index: 0,
        name: check_name.to_string(),
        input_hash: input_hash.to_string(),
        resource_identity: CheckResourceIdentityInput::Configured {
            name: check_name.to_string(),
            check: check.clone(),
            memory_class: plan.memory_class,
        },
        command: String::new(),
        stream_id: String::new(),
        env: Vec::new(),
        transport,
        verdict_environment_names: plan.verdict_environment_names.clone(),
        timeout_ms,
        executor: placement.selector.clone(),
        verdict_platforms: placement.verdict_platforms.clone(),
        resource_class: plan.resource_class,
        infra_scopes,
        avoid_executor_ids: Vec::new(),
    }
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct ContractCompileProof {
    pub lane: crate::compile_hold::evaluator::LaneProof,
    pub evidence_lanes: std::collections::BTreeSet<String>,
}

#[derive(Debug, Clone)]
#[doc(hidden)]
pub struct CheckContractSnapshot {
    pub context: ManualCheckCacheContext,
    pub sealed_coordinate: crate::cache::SealedCheckCoordinate,
    pub repository_path: String,
    pub change: BaseRelativeChange,
    pub governing_revision: ConfigRevision,
    pub workspace_policy: Option<cairn_config::project_settings::ExecutionProjectPolicy>,
    pub sealed_workspace_check: Option<cairn_common::executor_protocol::WorkspaceCheckConfig>,
    pub configured_check: CheckCommand,
    pub placement: crate::check_placement::EffectiveCheckPlacement,
    pub plan: CheckPlan,
    pub related: Option<RelatedSelection>,
    pub timeout_ms: u64,
    pub capture: Option<CheckCapture>,
    pub project_caches: Option<Box<cairn_common::executor_protocol::ProjectCacheDispatch>>,
    pub compile_proof: Option<ContractCompileProof>,
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
impl CheckContractSnapshot {
    pub fn for_cadence_test(host: &dyn ChecksHost, platform: &str) -> Self {
        Self::for_cadence_test_with_pin(host, platform, None)
    }

    pub fn for_cadence_test_with_pin(
        host: &dyn ChecksHost,
        platform: &str,
        pin: Option<&str>,
    ) -> Self {
        let configured_check: CheckCommand =
            serde_yaml::from_str("command: echo checked\n").unwrap();
        let placement = crate::check_placement::EffectiveCheckPlacement {
            selector: Some(cairn_common::executor_protocol::ExecutorSelector {
                name: pin.map(str::to_string),
                os: Some(platform.into()),
                ..Default::default()
            }),
            verdict_platforms: vec![platform.into()],
            executor_name: pin.map(str::to_string),
            explicit_name_override: false,
            note: None,
        };
        Self {
            context: ManualCheckCacheContext {
                project_id: "p".into(),
                project_key: "cairn".into(),
                job_id: "main:p".into(),
                commit_sha: "tip".into(),
                tree_hash: "tree".into(),
                input_hash: "inputs".into(),
                cacheable: true,
                entry: None,
            },
            sealed_coordinate: crate::cache::SealedCheckCoordinate::new(
                "tip",
                ConfigRevision::InTreeCommit("tip".into()),
                "tree",
                "inputs",
            ),
            repository_path: host.config_dir().to_string_lossy().into_owned(),
            change: BaseRelativeChange {
                jj: cairn_core_base::jj::environment(host.jj_binary_path(), host.config_dir()),
                repository: host.config_dir().to_path_buf(),
                base: "tip".into(),
                head: "tip".into(),
                target: "main".into(),
                changed: vec![],
                base_entries: None,
                base_findings: None,
            },
            governing_revision: ConfigRevision::InTreeCommit("tip".into()),
            workspace_policy: None,
            sealed_workspace_check: None,
            configured_check,
            placement,
            plan: CheckPlan {
                workspace_inputs_reusable: true,
                compile_evidence: false,
                name: "rust-tests".into(),
                applies: true,
                command: "echo checked".into(),
                scope: CheckScope::Full,
                resource_class: cairn_config::project_settings::CheckResourceClass::Shared,
                verdict_environment_names: vec![],
                verdict_platforms: vec![platform.into()],
                reuse_refusal: None,
                verdict_runtime: vec![],
                verdict_executor_ids: None,
                config_error: None,
                memory_class: Default::default(),
                fixes: false,
            },
            related: None,
            timeout_ms: 1000,
            capture: None,
            project_caches: None,
            compile_proof: None,
        }
    }
}

impl CheckContractSnapshot {
    pub fn cadence_min_interval_ms(&self) -> Option<i64> {
        self.configured_check
            .main_cadence
            .as_ref()
            .map(|cadence| cadence.min_interval_ms())
    }
}
