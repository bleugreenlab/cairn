use super::*;
use crate::execution::cache::{
    record_fresh_check_observation, FreshCheckObservationWrite, SealedCheckCoordinate,
};
use crate::orchestrator::TurnEndSlot;
use cairn_checks::check_identity::check_input_hashes;
use cairn_common::identity::PrincipalRef;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;

#[doc(hidden)]
pub const TOOLS: &str = "rustc=fixture;bun=fixture";

#[doc(hidden)]
pub fn test_rows_for(results_json: &str) -> Vec<crate::execution::cache::CheckTestResultRow> {
    let parsed: ParsedCheckResult = serde_json::from_str(results_json).unwrap();
    if !parsed.is_test_runner() {
        return Vec::new();
    }
    let row = |index: usize, status: &str| crate::execution::cache::CheckTestResultRow {
        test_id: format!("src/fixture.test.ts > case {index}"),
        status: status.into(),
        duration_ms: Some(1),
        attempt_count: Some(1),
        failure_excerpt: (status == "failed").then(|| "AssertionError".into()),
        skip_reason: None,
        declaration_source: None,
        flaky: false,
        started_offset_ms: None,
        duration_approximate: false,
    };
    (0..parsed.passed)
        .map(|index| row(index, "passed"))
        .chain((0..parsed.failed).map(|index| row(parsed.passed + index, "failed")))
        .collect()
}

#[doc(hidden)]
pub struct Fixture {
    #[doc(hidden)]
    pub root: tempfile::TempDir,
    #[doc(hidden)]
    pub orch: Orchestrator,
    #[doc(hidden)]
    pub db: Arc<LocalDb>,
    #[doc(hidden)]
    pub checks: HashMap<String, CheckCommand>,
    #[doc(hidden)]
    pub tools: String,
    #[doc(hidden)]
    pub observation_platform: String,
    #[doc(hidden)]
    pub name: String,
    #[doc(hidden)]
    pub results_json: String,
    #[doc(hidden)]
    pub ran_at: i64,
    #[doc(hidden)]
    pub complete: bool,
}

impl Fixture {
    #[doc(hidden)]
    pub async fn new(name: &str) -> Self {
        let root = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(root.path().join("checks.db"))
                .await
                .unwrap(),
        );
        db.execute_script(
            "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at)
             VALUES('project-a','default','P','P','/tmp/project-a',1,1);",
        )
        .await
        .unwrap();
        let state = Arc::new(DbState::new(
            db.clone(),
            Arc::new(SearchIndex::open_or_create(root.path().join("search")).unwrap()),
        ));
        let orch = Orchestrator::builder(
            state,
            Arc::new(TestServicesBuilder::new().build()),
            root.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let check = serde_yaml::from_str(
            "command: bun run check:migrations\nwhen: review\npolicy: gate\nbaseRelative: true\nimpact: [src-tauri/**]\nexecutor: {requiredToolchains: [bun]}\n"
        ).unwrap();
        Self {
            root,
            orch,
            db,
            checks: HashMap::from([(name.into(), check)]),
            tools: TOOLS.into(),
            observation_platform: crate::execution::check_identity::gating_platform().into(),
            name: name.into(),
            results_json: r#"{"parser":"tsc","complete":true,"passed":0,"failed":0,"skipped":0,"failures":[]}"#.into(),
            ran_at: 100,
            complete: true,
        }
    }
    #[doc(hidden)]
    pub fn environment(&self) -> String {
        let check = &self.checks[&self.name];
        cairn_checkenv::verdict_environment_with_runtime(
            &cairn_checkenv::verdict_environment_hash(
                crate::execution::check_identity::verdict_environment_names(check),
                |name| std::env::var(name).ok(),
            ),
            &crate::execution::check_identity::expected_verdict_runtime(
                &crate::execution::check_identity::verdict_runtime(check),
                &self.tools,
            ),
        )
    }

    #[doc(hidden)]
    pub fn observe(&self, head: &OwnedHeadVerdictKeys, passed: bool, id: &str) {
        self.observe_at_cadence(head, passed, id, "review");
    }

    #[doc(hidden)]
    pub fn observe_at_cadence(
        &self,
        head: &OwnedHeadVerdictKeys,
        passed: bool,
        id: &str,
        cadence: &str,
    ) {
        self.observe_recorded(
            head,
            passed,
            id,
            cadence,
            cairn_checkenv::check_semantics_identity(),
        );
    }

    #[doc(hidden)]
    pub fn observe_recorded(
        &self,
        head: &OwnedHeadVerdictKeys,
        passed: bool,
        id: &str,
        cadence: &str,
        build: &str,
    ) {
        self.observe_recorded_as(
            head,
            passed,
            id,
            cadence,
            &format!("runner-{build}"),
            Some(build),
        );
    }

    #[doc(hidden)]
    pub fn observe_recorded_as(
        &self,
        head: &OwnedHeadVerdictKeys,
        passed: bool,
        id: &str,
        cadence: &str,
        runner_build: &str,
        semantics: Option<&str>,
    ) {
        let input = &head.input_hashes[&self.name];
        record_fresh_check_observation(
            self.db.clone(),
            FreshCheckObservationWrite {
                executor_protocol_version: None,
                manual_handle: None,
                publication_id: None,
                sealed_coordinate: SealedCheckCoordinate::new(
                    &head.commit_sha,
                    head.governing_revision.clone(),
                    &head.tree_hash,
                    input,
                ),
                id: id.into(),
                public_handle: format!("{id:0<24}"),
                nested_sandbox_lane: None,
                project_id: "project-a".into(),
                commit_sha: head.commit_sha.clone(),
                governing_revision: head.governing_revision.clone(),
                tree_hash: head.tree_hash.clone(),
                check_name: self.name.clone(),
                input_hash: input.clone(),
                environment_fingerprint: "fixture-environment".into(),
                verdict_platform: Some(self.observation_platform.clone()),
                verdict_arch: Some(std::env::consts::ARCH.into()),
                verdict_environment_hash: Some(self.environment()),
                exit_code: if passed { 0 } else { 1 },
                verdict: if passed { "passed" } else { "failed" }.into(),
                failure_kind: None,
                complete: self.complete,
                reusable: self.complete,
                non_reusable_reason: None,
                parser_version: crate::execution::check_identity::CHECK_PARSER_VERSION as i64,
                result_schema_version: crate::execution::check_identity::CHECK_RESULT_SCHEMA_VERSION
                    as i64,
                ran_at: self.ran_at,
                duration_ms: 10,
                job_id: Some("job-a".into()),
                run_id: None,
                cadence: cadence.into(),
                executor_id: None,
                executor_device_id: None,
                executor_connection_generation: None,
                executor_cell_id: None,
                executor_lease_epoch: None,
                executor_started_at_unix_ms: None,
                executor_finished_at_unix_ms: None,
                runner_build_id: Some(runner_build.into()),
                check_semantics_id: semantics.map(str::to_string),
                toolchain_fingerprint: Some(self.tools.clone()),
                output_tail: format!("original evidence on {}", head.commit_sha),
                target_results_json: Some(self.results_json.clone()),
                selection: None,
                deferred_count: 0,
                plan_audit_state: None,
                plan_audit_note: None,
                audit_findings: vec![],
                phases: None,
                execution_warmth: None,
                cell_origin: None,
                build_jobs: None,
                tests: test_rows_for(&self.results_json),
                infra_reset_scopes: vec![],
                compile_diagnostic_json: None,
                failure_signature: None,
                placement_facts: None,
                substrate_shape: None,
            },
        )
        .unwrap();
    }
}

#[doc(hidden)]
pub fn captured_keys(
    f: &Fixture,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    head: &str,
    base: &str,
) -> OwnedHeadVerdictKeys {
    keys_by(f, jj, store, head, base, check_input_hashes)
}

#[doc(hidden)]
pub fn captured_keys_under(
    f: &Fixture,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    head: &str,
    base: &str,
    semantics: &str,
) -> OwnedHeadVerdictKeys {
    keys_by(
        f,
        jj,
        store,
        head,
        base,
        |checks, inputs, entries, tree_hash, basis| {
            check_input_hashes_under_semantics(checks, inputs, entries, tree_hash, basis, semantics)
        },
    )
}

#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub fn captured_whole_suite_keys(
    f: &Fixture,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    head: &str,
    base: &str,
) -> OwnedHeadVerdictKeys {
    keys_by(
        f,
        jj,
        store,
        head,
        base,
        cairn_checks::check_identity::whole_suite_input_hashes,
    )
}

fn keys_by(
    f: &Fixture,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    head: &str,
    base: &str,
    keyed: impl Fn(
        &HashMap<String, CheckCommand>,
        &ResolvedInputs,
        Option<&[(String, String)]>,
        &str,
        ChangeBasis<'_>,
    ) -> HashMap<String, String>,
) -> OwnedHeadVerdictKeys {
    let entries = cairn_core_base::jj::tree_entries(jj, store, head).unwrap();
    let blobs = TreeBlobs {
        jj,
        repository: store,
    };
    let snapshot = TreeSnapshot::new(Some(&entries), &blobs);
    let inputs = ResolvedInputs::resolve(&f.checks, &HashMap::new(), &snapshot);
    let changed = logical_changed_files(jj, store, base, head).unwrap();
    let tree_hash = logical_tree_hash(jj, store, head).unwrap();
    let input_hashes = keyed(
        &f.checks,
        &inputs,
        Some(&entries),
        &tree_hash,
        ChangeBasis::Against {
            changed: &changed,
            base_entries: None,
            base_findings: None,
        },
    );
    OwnedHeadVerdictKeys {
        base_lint: None,
        tree_hash,
        input_hashes,
        job_id: "job-a".into(),
        commit_sha: head.into(),
        base_commit: Some(base.into()),
        earlier_builds: Vec::new(),
        governing_revision: ConfigRevision::InTreeCommit(head.into()),
        expected_toolchain: f.tools.clone(),
    }
}

pub struct LandedWaveFixture {
    slot: TurnEndSlot,
    pub orch: Orchestrator,
    pub db: Arc<LocalDb>,
    pub head: String,
    pub landed: String,
    _root: tempfile::TempDir,
}

impl LandedWaveFixture {
    pub fn wave_cancelled(&self) -> bool {
        self.slot.is_cancelled()
    }
}

pub async fn landed_wave() -> Option<LandedWaveFixture> {
    let bin = jj_bin()?;
    let check = |command: &str, impact: &str| -> CheckCommand {
        serde_yaml::from_str(&format!(
            "command: {command}\nwhen: review\npolicy: advisory\nimpact: [{impact}]\nexecutor: {{requiredToolchains: [bun]}}\n"
        ))
        .unwrap()
    };
    let mut f = Fixture::new("lint-a").await;
    f.orch.jj_binary_path = bin.clone();
    f.checks = HashMap::from([
        ("lint-a".to_string(), check("bun run lint-a", "src/**")),
        ("tests-b".to_string(), check("bun run tests-b", "src/**")),
        ("docs-c".to_string(), check("bun run docs-c", "docs/**")),
    ]);
    let mut write_check = check("bun run write-d", "src/**");
    write_check.when = CheckWhen::Write;
    f.checks.insert("write-d".into(), write_check);
    let repo = f.root.path().join("repo");
    for dir in [".cairn", "src", "docs"] {
        std::fs::create_dir_all(repo.join(dir)).unwrap();
    }
    init_project(&repo);
    let mut config = "checks:\n".to_string();
    for (name, command, impact) in [
        ("lint-a", "bun run lint-a", "src/**"),
        ("tests-b", "bun run tests-b", "src/**"),
        ("docs-c", "bun run docs-c", "docs/**"),
    ] {
        config.push_str(&format!(
            "  {name}:\n    command: {command}\n    when: review\n    policy: advisory\n    executor: {{requiredToolchains: [bun]}}\n    impact: [{impact}]\n"
        ));
    }
    config.push_str(
        "  write-d:\n    command: bun run write-d\n    executor: {requiredToolchains: [bun]}\n    when: write\n    policy: advisory\n    impact: ['src/**']\n",
    );
    std::fs::write(repo.join(".cairn/config.yaml"), config).unwrap();
    std::fs::write(repo.join("src/lib.txt"), "one").unwrap();
    std::fs::write(repo.join("docs/guide.txt"), "guide").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "contract"]);
    let base = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("src/lib.txt"), "two").unwrap();
    git(&repo, &["add", "-A"]);
    git(&repo, &["commit", "-qm", "the judged change"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);

    let recipe = serde_json::json!({
        "recipe": {
            "id": "r", "name": "Recipe", "description": null, "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
            ],
            "edges": [
                {"id": "edge-1", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "create-pr", "targetNodeId": "pr", "targetHandle": "create-pr"}
            ]
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "issue-a", "projectId": "project-a", "triggerType": "manual"},
        "createdAt": 1
    })
    .to_string();
    f.db.execute(
        "UPDATE projects SET repo_path=?1 WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    f.db.execute(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('issue-a','project-a',1,'I','active',1,1)",
        (),
    )
    .await
    .unwrap();
    f.db.execute(
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
           VALUES('exec-a','r','issue-a','project-a','running',?1,1,1)",
        (recipe,),
    )
    .await
    .unwrap();
    f.db.execute_script(
        "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
           VALUES('job-a','project-a','issue-a','exec-a','builder','complete','builder','builder','review-branch','main',1,1);
         INSERT INTO action_runs(id,execution_id,recipe_node_id,action_config_id,issue_id,project_id,status,created_at,parent_job_id)
           VALUES('pr-run','exec-a','pr','builtin:pr','issue-a','project-a','blocked',2,'job-a');",
    )
    .await
    .unwrap();
    f.db.execute(
        "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,body,source_branch,target_branch,status,opened_at,updated_at,head_sha)
           VALUES('mr-a','job-a','project-a','issue-a','T','B','review-branch','main','open',1,1,?1)",
        (head.clone(),),
    )
    .await
    .unwrap();

    f.tools = cairn_checkenv::expected_toolchain_identity_in(&repo);
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    let store = cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    let judged = captured_keys(&f, &jj, &store, &head, &base);
    let plan = Arc::new(WavePlan {
        changed_paths: None,
        base_lint: None,
        capture: None,
        governing_revision: None,
        head: head.clone(),
        base: base.clone(),
        tree_hash: judged.tree_hash.clone(),
        checks: f.checks.clone(),
        applicable_names: HashSet::from(["lint-a".into(), "tests-b".into()]),
        whole_suite_hashes: Default::default(),
        input_hashes: judged.input_hashes.clone(),
        expected_toolchain: judged.expected_toolchain.clone(),
        unsupported: BTreeMap::new(),
    });
    let slot = f.orch.try_begin_turn_end_checks("job-a", "wave-1").unwrap();
    f.db.execute(
        "INSERT INTO turn_end_check_attempts(id,job_id,state,sealed_commit,plan_json,created_at,updated_at)
           VALUES('wave-1','job-a','submitted',?1,?2,1,1)",
        (head.clone(), serde_json::to_string(plan.as_ref()).unwrap()),
    )
    .await
    .unwrap();
    f.db.execute(
        "UPDATE jobs SET turn_end_check_attempt_id='wave-1' WHERE id='job-a'",
        (),
    )
    .await
    .unwrap();
    slot.cancel().set_runtime_status("wave-1", plan.clone());
    f.name = "lint-a".into();
    f.observe(&judged, true, "lint-a-pass");

    git(&repo, &["checkout", "-q", "main"]);
    std::fs::write(repo.join("src/other.txt"), "main advanced").unwrap();
    git(&repo, &["add", "-A"]);
    git(
        &repo,
        &["commit", "-qm", "main advanced while the wave ran"],
    );
    git(&repo, &["checkout", "-q", "review-branch"]);
    git(&repo, &["rebase", "-q", "main"]);
    let landed = git_stdout(&repo, &["rev-parse", "HEAD"]);
    git(&repo, &["update-ref", "refs/heads/main", &landed]);
    cairn_core_base::jj::import_git(&jj, &store).unwrap();
    assert_ne!(landed, head);
    assert_eq!(
        cairn_vcs::resolve_coordinate(&store, "review-branch")
            .await
            .unwrap(),
        landed,
        "the landing moved the node's branch"
    );
    f.name = "write-d".into();
    let landed_keys = captured_keys(&f, &jj, &store, &landed, &base);
    f.observe(&landed_keys, false, "write-d-fail");
    f.orch.invalidate_node_check_status("job-a", "test-landing");

    Some(LandedWaveFixture {
        slot,
        orch: f.orch,
        db: f.db,
        head,
        landed,
        _root: f.root,
    })
}

pub const SETUP_ONLY_CONFIG: &[u8] = b"setupCommands: [bun install]\n";
pub const UNPARSEABLE_CONFIG: &[u8] = b"checks: [unterminated\n";
pub const NOT_UTF8_CONFIG: &[u8] = b"\xff\xfe";

#[derive(Clone, Copy)]
pub enum HeadConfig {
    InTree(Option<&'static [u8]>),
    UntrustedInTree,
    Workspace(Option<&'static [u8]>),
    StorelessWorkspace,
}

#[doc(hidden)]
pub async fn configured(config: HeadConfig) -> (Fixture, std::path::PathBuf) {
    let f = Fixture::new("unused").await;
    let repo = f.root.path().join("repo");
    std::fs::create_dir_all(repo.join(".cairn")).unwrap();
    init_project(&repo);
    if let HeadConfig::InTree(Some(bytes)) = config {
        std::fs::write(repo.join(".cairn/config.yaml"), bytes).unwrap();
        git(&repo, &["add", "-A"]);
        git(&repo, &["commit", "-qm", "config"]);
    }
    f.db.execute(
        "UPDATE projects SET repo_path=?1, default_branch='main' WHERE id='project-a'",
        (repo.to_string_lossy().into_owned(),),
    )
    .await
    .unwrap();
    if matches!(
        config,
        HeadConfig::Workspace(_) | HeadConfig::StorelessWorkspace
    ) {
        f.db.execute(
            "UPDATE projects SET config_source='workspace' WHERE id='project-a'",
            (),
        )
        .await
        .unwrap();
    }
    if !matches!(config, HeadConfig::UntrustedInTree) {
        crate::projects::library_trust::trust_for_test(&f.db, "project-a").await;
    }
    if let HeadConfig::Workspace(bytes) = config {
        let creator = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let store =
            ProjectConfigStore::initialize(&f.orch.config_dir, "project-a", &creator).unwrap();
        if let Some(bytes) = bytes {
            let head = store.snapshot().unwrap();
            store
                .transaction(
                    head.sha(),
                    &creator,
                    "configuration",
                    &[StoreEffect::Write {
                        path: "config.yaml".into(),
                        bytes: bytes.to_vec(),
                    }],
                )
                .unwrap();
        }
    }
    (f, repo)
}

pub struct SubmittedNode {
    pub orch: Orchestrator,
    pub db: Arc<LocalDb>,
    pub head: String,
    _root: tempfile::TempDir,
}

pub async fn submitted_node(config: HeadConfig) -> Option<SubmittedNode> {
    let bin = jj_bin()?;
    let (mut f, repo) = configured(config).await;
    f.orch.jj_binary_path = bin.clone();
    git(&repo, &["checkout", "-qb", "review-branch"]);
    std::fs::write(repo.join("shared.rs"), "branch\n").unwrap();
    git(&repo, &["commit", "-qam", "branch work"]);
    let head = git_stdout(&repo, &["rev-parse", "HEAD"]);
    f.db.execute_script(
        "INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
           VALUES('issue-a','project-a',1,'I','active',1,1);
         INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
           VALUES('exec-a','r','issue-a','project-a','running',1,1);
         INSERT INTO jobs(id,project_id,issue_id,execution_id,status,node_name,uri_segment,branch,base_branch,submission_gate,created_at,updated_at)
           VALUES('job-a','project-a','issue-a','exec-a','running','builder','builder','review-branch','main',1,1,1);",
    )
    .await
    .unwrap();
    f.db.execute(
        "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,body,source_branch,target_branch,status,opened_at,updated_at,head_sha)
           VALUES('mr-a','job-a','project-a','issue-a','T','B','review-branch','main','open',1,1,?1)",
        (head.clone(),),
    )
    .await
    .unwrap();
    f.db.execute(
        "INSERT INTO pr_submissions(id,project_id,issue_id,execution_id,job_id,node_id,merge_request_id,branch,head_oid,generation,artifact_id,artifact_version,submitted_at_ms)
           VALUES('submission-a','project-a','issue-a','exec-a','job-a','builder','mr-a','review-branch',?1,1,'artifact-a',1,1)",
        (head.clone(),),
    )
    .await
    .unwrap();
    let jj = cairn_core_base::jj::environment(&bin, &f.orch.config_dir);
    cairn_core_base::jj::coordinate_repository(&jj, &f.orch.config_dir, &repo).unwrap();
    Some(SubmittedNode {
        orch: f.orch,
        db: f.db,
        head,
        _root: f.root,
    })
}
