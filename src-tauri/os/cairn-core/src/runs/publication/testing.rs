use super::*;
use crate::callback::types::McpCallbackRequest;
use crate::runs::batches::{detached, BatchControl, PersistedSettlement};
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, jj_bin};
use cairn_core_base::jj::JjEnv;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use std::path::PathBuf;
use std::sync::Arc;

/// A project Git repository with its Cairn-managed jj store (the store
/// `project_store_dir` derives under `_home`, backed by the repository as
/// external Git) holding a `feature` bookmark, plus everything the runner
/// has in hand at publication time: the routed request, the sealed delta,
/// and the publication target. Git object reads go to `repository`; jj
/// bookmark and view operations go to `target.store_dir`.
pub struct Straddle {
    pub _home: tempfile::TempDir,
    pub _repo: tempfile::TempDir,
    pub jj_bin: String,
    pub jj: JjEnv,
    pub repository: PathBuf,
    pub target: RunnerPublicationTarget,
    pub request: CellRequest,
    pub delta: crate::fleet::MutationDelta,
    /// The commit the batch was routed at.
    pub base: String,
    /// Where the bookmark stands when the batch tries to publish.
    pub head: String,
}

impl Straddle {
    pub fn store(&self) -> &std::path::Path {
        &self.target.store_dir
    }

    /// The orchestrator config directory the store lives under.
    pub fn home(&self) -> &std::path::Path {
        self._home.path()
    }

    pub fn jj_bin(&self) -> &str {
        &self.jj_bin
    }

    pub fn bookmark(&self) -> String {
        self.jj
            .run(
                self.store(),
                &[
                    "log",
                    "-r",
                    "feature",
                    "--no-graph",
                    "-T",
                    "commit_id",
                    "--ignore-working-copy",
                ],
                "read the bookmark",
            )
            .unwrap()
    }

    pub fn blob(&self, commit: &str, path: &str) -> String {
        git_stdout(&self.repository, &["show", &format!("{commit}:{path}")])
    }

    pub fn description(&self, commit: &str) -> String {
        git_stdout(&self.repository, &["log", "-1", "--format=%B", commit])
    }
}

/// Build the straddle. `advance` is what a sibling lands on the bookmark
/// while the batch runs, or `None` for the ordinary unmoved case; `batch` is
/// what the agent's batch wrote. Both are sealed off to the side, parented
/// at the routed commit and referenced by nothing, which is the shape a
/// delta actually arrives in. `None` when jj is not resolvable here.
pub async fn straddle(
    advance: Option<&[(&str, &str)]>,
    batch: &[(&str, &str)],
) -> Option<Straddle> {
    let bin = jj_bin()?;
    let home = tempfile::tempdir().unwrap();
    let repo = tempfile::tempdir().unwrap();
    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let repository = std::fs::canonicalize(repo.path()).unwrap();
    let path = repository.as_path();

    git(path, &["init", "-q", "-b", "main"]);
    git(path, &["config", "user.email", "p@e.com"]);
    git(path, &["config", "user.name", "p"]);
    std::fs::write(path.join("advanced.rs"), "before\n").unwrap();
    std::fs::write(path.join("mine.rs"), "base\n").unwrap();
    git(path, &["add", "-A"]);
    git(path, &["commit", "-q", "-m", "base"]);
    let base = git_stdout(path, &["rev-parse", "HEAD"]);

    let side = |files: &[(&str, &str)], message: &str| {
        git(path, &["checkout", "-q", "--detach", &base]);
        for (name, content) in files {
            std::fs::write(path.join(name), content).unwrap();
        }
        git(path, &["add", "-A"]);
        git(path, &["commit", "-q", "-m", message]);
        git_stdout(path, &["rev-parse", "HEAD"])
    };
    let sibling = advance.map(|files| side(files, "a sibling lands"));
    let delta_commit = side(batch, "the batch");
    git(path, &["checkout", "-q", "main"]);

    // The store production resolves for this project: keyed by the same
    // repository path the project row carries, under the orchestrator's
    // config directory.
    let store = cairn_core_base::jj::project_store_dir(home.path(), &repository);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repository).unwrap();
    jj.run(
        &store,
        &[
            "bookmark",
            "create",
            "feature",
            "-r",
            &base,
            "--ignore-working-copy",
        ],
        "create the job bookmark",
    )
    .unwrap();
    jj.run(
        &store,
        &["git", "export", "--ignore-working-copy"],
        "export the job bookmark",
    )
    .unwrap();
    let head = match sibling {
        None => base.clone(),
        Some(sibling) => {
            // Through the same sanctioned barrier the runner uses, so the
            // sibling's advance reaches the branch ref exactly as a real
            // landing would.
            cairn_core_base::jj::publish_logical_head_exported(
                &jj,
                &store,
                "feature",
                &base,
                cairn_core_base::jj::ProposedPublication::DeltaCommit(sibling.into()),
                None,
                cairn_vcs::PublicationMode::Child {
                    description: "a sibling lands".into(),
                },
            )
            .await
            .unwrap()
            .landed
            .head
        }
    };

    let request = CellRequest {
        request_id: "request".into(),
        attempt_id: "attempt-3231".into(),
        project_id: "project".into(),
        repository: cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
            project_id: "project".into(),
            repository_id: "repository".into(),
            absolute_path: repository.to_string_lossy().into_owned(),
        },
        base_commit: base.clone(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: cairn_common::wire_vocabulary::CellPriority::ReviewCheck,
        wait_horizon_unix_ms: u64::MAX,
        waiting_since_unix_ms: 0,
        timeout_ms: 1_000,
        mutation_policy: cairn_common::executor_protocol::MutationPolicy::AllowDelta,
        // The job that routed (and so parked) the batch, which its sealed
        // result names.
        requesting_job_id: Some(FEATURE_JOB.into()),
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        home_affinity: None,
        publication: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };
    let target = RunnerPublicationTarget {
        project_id: "project".into(),
        repository_identity: request.repository.identity(),
        repository: repository.clone(),
        store_dir: store,
        git_common_dir: repository.join(".git"),
        branch: "feature".into(),
    };
    let delta = crate::fleet::MutationDelta {
        base_commit: base.clone(),
        delta_commit,
        upload_receipt: None,
    };
    Some(Straddle {
        _home: home,
        _repo: repo,
        jj_bin: bin,
        jj,
        repository,
        target,
        request,
        delta,
        base,
        head,
    })
}

/// The live owner of the `feature` branch.
pub const FEATURE_JOB: &str = "job-feature";

/// The live owner of the `later` branch the hold tests publish to.
pub const LATER_JOB: &str = "job-later";

/// An orchestrator over `fx`'s managed store: its config directory is the
/// one the store was derived under, the project row carries the real
/// repository path (so `project_store_dir` resolves to `fx.target.store_dir`),
/// and each branch the tests publish to has a live managed owner job, as
/// branch preparation requires.
pub async fn orchestrator(fx: &Straddle) -> Orchestrator {
    orchestrator_with_ports(fx, crate::surface_testing::surface_ports()).await
}

pub async fn orchestrator_with_ports(
    fx: &Straddle,
    ports: crate::surface_ports::SurfacePorts,
) -> Orchestrator {
    orchestrator_with_services(fx, ports, TestServicesBuilder::new().build()).await
}

/// [`orchestrator_with_ports`] over caller-built services, for a test that
/// reaches a remote (GitHub over a mocked HTTP client, origin through real
/// git).
pub async fn orchestrator_with_services(
    fx: &Straddle,
    ports: crate::surface_ports::SurfacePorts,
    services: cairn_core_base::services::Services,
) -> Orchestrator {
    let db = cairn_core_base::storage::migrated_test_db("run-slot-publication-test.db").await;
    let repo_sql = fx.repository.to_string_lossy().replace('\'', "''");
    db.execute_script(format!(
        "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
           VALUES ('project', 'default', 'Project', 'proj', '{repo_sql}', 'main', 1, 1);
         INSERT INTO issues (id, project_id, number, title, status, created_at, updated_at)
           VALUES ('issue-1', 'project', 1, 'Issue', 'active', 1, 1);
         INSERT INTO executions (id, recipe_id, issue_id, project_id, status, started_at, seq)
           VALUES ('exec-1', 'recipe-default', 'issue-1', 'project', 'running', 1, 1);
         INSERT INTO jobs (id, execution_id, recipe_node_id, issue_id, project_id, status, branch, base_branch, uri_segment, created_at, updated_at)
           VALUES ('{FEATURE_JOB}', 'exec-1', 'node', 'issue-1', 'project', 'running', 'feature', NULL, 'feature-node', 1, 1),
                  ('{LATER_JOB}', 'exec-1', 'node', 'issue-1', 'project', 'running', 'later', NULL, 'later-node', 1, 1);
         INSERT INTO runs (id, issue_id, project_id, job_id, status, created_at, updated_at)
           VALUES ('run-feature', 'issue-1', 'project', '{FEATURE_JOB}', 'live', 1, 1),
                  ('run-later', 'issue-1', 'project', '{LATER_JOB}', 'live', 1, 1);"
    ))
    .await
    .unwrap();
    let config_dir = fx._home.path().to_path_buf();
    let db_state = Arc::new(DbState::new(
        Arc::new(db),
        Arc::new(SearchIndex::open_or_create(config_dir.join("search-index.db")).unwrap()),
    ));
    let orch = Orchestrator::builder(db_state, Arc::new(services), config_dir, ports)
        .fixture_compute_budgets()
        .jj_binary_path(&fx.jj_bin)
        .build();
    crate::fleet::initialization::load_authoritative(&orch)
        .expect("resource-backed runner loads fleet admission settings");
    orch
}

pub fn own_delta<'a>(
    fx: &'a Straddle,
    request: &'a CellRequest,
    delta: &'a crate::fleet::MutationDelta,
    message: &'a str,
    slot: PreparedSlot,
) -> OwnDelta<'a> {
    OwnDelta {
        target: &fx.target,
        request,
        delta,
        message,
        author: None,
        slot,
        fold: DeltaFold::Integrate,
    }
}

/// Hold `fx`'s delta the way a failed publication does: the store takes
/// its objects, then the branch cannot take them. A branch that does not
/// exist yet cannot be prepared, the deterministic stand-in for anything
/// that stops an installed delta from landing.
pub async fn hold(orch: &Orchestrator, fx: &mut Straddle, branch: &str) -> held::HeldDelta {
    fx.target.branch = branch.into();
    match publish_visible_slot_delta(
        orch,
        &fx.target,
        &fx.request,
        &fx.delta,
        "the batch",
        None,
        None,
    )
    .await
    {
        Err(SlotPublicationError::Held { held, .. }) => *held,
        other => panic!("expected the delta to be held, got {other:?}"),
    }
}

/// Give `FEATURE_JOB` an agent whose run may capture a committing batch.
pub async fn seed_publisher_agent(orch: &Orchestrator) {
    let snapshot = serde_json::json!({
        "recipe": {
            "id": "recipe-default", "name": "Publication", "description": null,
            "trigger": "manual", "nodes": [], "edges": []
        },
        "agents": {
            "publisher": {
                "id": "publisher", "name": "Publisher", "description": "Publication",
                "prompt": "Publish", "tools": ["read", "write", "run"],
                "disallowedTools": null, "skills": null, "fence": "deny"
            }
        },
        "skills": {},
        "triggerContext": {
            "issueId": "issue-1", "projectId": "project", "triggerType": "manual"
        },
        "delegatedPackets": [],
        "createdAt": 1
    });
    orch.db
        .local
        .execute(
            "UPDATE executions SET snapshot=?1 WHERE id='exec-1'",
            (snapshot.to_string(),),
        )
        .await
        .unwrap();
    orch.db
        .local
        .execute(
            "UPDATE jobs SET agent_config_id='publisher' WHERE id=?1",
            (FEATURE_JOB.to_string(),),
        )
        .await
        .unwrap();
}

/// Grant `control`, a committing batch whose provisional row is recorded,
/// the way the fleet does once a machine takes it: the durable bind to the
/// branch's current head on `fx`'s `feature` bookmark, then acceptance. It
/// is `running` and holds its branch afterwards.
pub async fn bind_publication_batch(
    orch: &Orchestrator,
    fx: &Straddle,
    callback: &McpCallbackRequest,
    control: &BatchControl,
    request: &mut CellRequest,
) {
    let mut persisted =
        PersistedSettlement::for_test(Some("the batch"), Some(request.clone()), None)
            .publishing_to_for_test("project", &fx.repository, fx.store(), "feature", &fx.base);
    persisted.request = callback.clone();
    persisted.cwd = callback.cwd.clone();
    control.set_persisted(persisted);
    control
        .bind_at_grant(orch, request)
        .await
        .expect("grant binds");
    control.accept_grant();
    assert!(control.holds_branch());
    let row = detached::load(&orch.db.local, &control.request_id)
        .await
        .unwrap()
        .unwrap();
    assert!(row.holds_branch);
    assert_eq!(row.state, detached::DetachedState::Running);
}

/// How many `held_publications` rows are in `status`.
pub async fn held_publication_count(orch: &Orchestrator, status: &str) -> i64 {
    orch.db
        .local
        .query_one(
            "SELECT COUNT(*) FROM held_publications WHERE status = ?1",
            (status.to_string(),),
            |row| row.i64(0),
        )
        .await
        .unwrap()
}

/// A second batch routed at the same base but opened on the first batch's
/// unpublished commit, as an execution home that carried that commit
/// forward seals it: its parent is the first delta, and its own diff is
/// `files`.
pub fn absorbing_delta(
    fx: &Straddle,
    files: &[(&str, &str)],
) -> (CellRequest, crate::fleet::MutationDelta) {
    // Through a side index, never the working tree: jj owns the colocated
    // checkout's HEAD here, and a checkout would fight it.
    let path = fx.repository.as_path();
    let index = tempfile::tempdir().unwrap();
    let index = index.path().join("index");
    let plumb = |args: &[&str], input: Option<&str>| -> String {
        use std::io::Write as _;
        let mut child = std::process::Command::new("git")
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .current_dir(path)
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        child
            .stdin
            .take()
            .unwrap()
            .write_all(input.unwrap_or_default().as_bytes())
            .unwrap();
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?} failed");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    plumb(&["read-tree", &fx.delta.delta_commit], None);
    for (name, content) in files {
        let blob = plumb(&["hash-object", "-w", "--stdin"], Some(content));
        plumb(
            &[
                "update-index",
                "--add",
                "--cacheinfo",
                &format!("100644,{blob},{name}"),
            ],
            None,
        );
    }
    let tree = plumb(&["write-tree"], None);
    let commit = git_stdout(
        path,
        &[
            "commit-tree",
            &tree,
            "-p",
            &fx.delta.delta_commit,
            "-m",
            "the next batch",
        ],
    );
    let request = CellRequest {
        attempt_id: "attempt-next".into(),
        request_id: "request-next".into(),
        ..fx.request.clone()
    };
    let delta = crate::fleet::MutationDelta {
        base_commit: fx.base.clone(),
        delta_commit: commit,
        upload_receipt: None,
    };
    (request, delta)
}

/// A queued committing batch permits sibling writes, then binds its base
/// and unchanged home fence at grant. Its durable record survives restart.
/// Once granted, its row holds its branch until its
/// commit lands and the origin push an open pull request requires is done.
/// The landing and that push both name the batch's sealed result, so a
/// batch never reports itself as what blocks its own publication, while an
/// ordinary writer is refused by it until then. Once published it holds
/// nothing, though its call still waits inline for its write checks.
/// Stage `fx`'s delta as the upload `executor_id` makes for `request` on
/// its link `generation`, the way an executor's object channel does, and
/// return the receipt that upload is answered with.
pub fn stage_upload(
    orch: &Orchestrator,
    fx: &Straddle,
    request: &CellRequest,
    executor_id: &str,
    generation: u64,
    staging: &std::path::Path,
) -> cairn_common::executor_protocol::DeltaUploadReceipt {
    let (pack, index) =
        cairn_codec::transfer::build_delta_pack(&fx.repository, &fx.delta.delta_commit, &fx.base)
            .unwrap()
            .expect("the delta is packable");
    // The receipt hashes the raw pack exactly as uploaded to the runner.
    let validated = cairn_codec::transfer::validate_pack(
        &pack,
        cairn_codec::transfer::PackLimits::default(),
        &std::env::temp_dir(),
    )
    .unwrap();
    assert_eq!(
        validated.index, index,
        "the delta pack index is deterministic"
    );
    let receipt = cairn_common::executor_protocol::DeltaUploadReceipt {
        receipt_id: format!("receipt-{}", request.attempt_id),
        coordinate: cairn_common::executor_protocol::ObjectTransferCoordinate {
            repository: request.repository.identity(),
            request_id: request.request_id.clone(),
            attempt_id: request.attempt_id.clone(),
            executor_id: executor_id.into(),
            connection_generation: generation,
        },
        base_commit: fx.base.clone(),
        delta_commit: fx.delta.delta_commit.clone(),
        content_hash: cairn_codec::transfer::content_sha256(&pack),
        pack_checksum: validated.manifest.pack_checksum.clone(),
    };
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_millis() as u64;
    orch.object_plane
        .issue_credential(executor_id, "device", "runner", generation, now);
    std::fs::create_dir_all(staging).unwrap();
    let received = staging.join(format!(".incoming-{}.pack", receipt.receipt_id));
    std::fs::write(&received, &pack).unwrap();
    orch.object_plane
        .stage_delta(staging, receipt.clone(), &received)
        .unwrap();
    receipt
}
pub async fn landed_head(orch: &Orchestrator, attempt_id: &str) -> String {
    orch.db
        .local
        .query_opt(
            "SELECT landed_head FROM held_publications WHERE attempt_id = ?1",
            (attempt_id.to_string(),),
            |row| row.opt_text(0),
        )
        .await
        .unwrap()
        .flatten()
        .unwrap_or_else(|| panic!("{attempt_id} recorded where it landed"))
}

/// Finish the ordinary landing of a fixture's already-exported head.
pub async fn finish_exported_landing(
    orch: &Orchestrator,
    store_dir: &Path,
    branch: &str,
    head: &str,
) -> Result<(), String> {
    climb_landing_rungs(
        orch,
        &LandingRungs {
            project_id: "project",
            store_dir,
            branch,
            routed: Some(RoutedLanding {
                job_id: FEATURE_JOB,
                project_id: "project",
                db: &orch.db.local,
            }),
            admission: crate::orchestrator::BatchAdmission::None,
        },
        head,
        Ok(()),
    )
    .await
    .published
}

pub fn identity_request(project_id: &str, repository_id: &str) -> CellRequest {
    CellRequest {
        request_id: "request".into(),
        attempt_id: "attempt".into(),
        project_id: project_id.into(),
        repository: cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
            project_id: project_id.into(),
            repository_id: repository_id.into(),
            absolute_path: "/repository".into(),
        },
        base_commit: "base".into(),
        command: "true".into(),
        command_class: cairn_common::executor_protocol::CellCommandClass::Other,
        placement_work_class: cairn_common::executor_protocol::PlacementWorkClass::AgentSessions,
        owner: None,
        cwd: String::new(),
        env: Vec::new(),
        priority: cairn_common::wire_vocabulary::CellPriority::AgentInteractive,
        wait_horizon_unix_ms: 1,
        waiting_since_unix_ms: 0,
        timeout_ms: 1,
        mutation_policy: cairn_common::executor_protocol::MutationPolicy::PureVerdict,
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        home_affinity: None,
        publication: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    }
}

/// Offer a fixture delta through ordinary publication, preserving the error
/// classification for tests that expect an installed delta to be held.
pub async fn publish_delta(
    orch: &Orchestrator,
    fx: &Straddle,
    request: &CellRequest,
    delta: &crate::fleet::MutationDelta,
    message: &str,
) -> Result<SlotPublication, SlotPublicationError> {
    publish_visible_slot_delta(orch, &fx.target, request, delta, message, None, None).await
}

pub fn expect_landed(publication: SlotPublication) -> cairn_vcs::LogicalHeadPublication {
    match publication.outcome {
        SlotPublicationOutcome::Published { landed, .. } => landed,
        other => panic!("expected a publication, found {other:?}"),
    }
}
