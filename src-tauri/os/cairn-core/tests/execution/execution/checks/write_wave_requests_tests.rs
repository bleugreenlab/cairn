use cairn_checks::board::WaveProgress;
use cairn_checks::write_wave::waiting::{await_write_check_wave, InlineWaitBounds};
use cairn_common::executor_protocol::{
    CellExecutionMeta, CellOutcome, CellRequest, ExecutorMessage, MutationPolicy,
    ProcessBatchItemOutcome, TrackedModificationEvidence,
};
use cairn_core::execution::checks::write_wave::{
    run_write_checks_after_seal_inner, WriteChecksInFlightGuard,
};
use cairn_core::execution::checks::{requests, write_wave};
use cairn_core::internal::fleet::{CoreFleetExt as _, DispatchFleetExt as _};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::runs::branch::BranchResolution;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::run_context::RunContext;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, RowExt as _, SearchIndex};
use cairn_db::storage::check_transports;
use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::mpsc;

const JOB: &str = "job";
const BRANCH: &str = "agent/feature";
const VERDICTS: [&str; 3] = ["alpha", "beta", "gamma"];
const HELD: &str = "beta";
const UNDECLARED: &str = "gamma";
const DEADLINE: Duration = Duration::from_secs(60);

fn commit(repo: &Path, files: &[(&str, &str)], message: &str) -> String {
    for (path, content) in files {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git_stdout(repo, &["rev-parse", "HEAD"])
}

fn contract() -> String {
    let mut config = String::from(
        "checks:\n  \
         fmt-a:\n    command: fix a.txt\n    when: write\n    fixes: true\n    verdictPlatforms: []\n    impact:\n      - a.txt\n  \
         fmt-b:\n    command: fix b.txt\n    when: write\n    fixes: true\n    impact:\n      - b.txt\n",
    );
    for verdict in VERDICTS {
        config.push_str(&format!(
            "  {verdict}:\n    command: echo {verdict}\n    when: write\n    impact:\n      - \"**\"\n"
        ));
    }
    config
}

fn fixed(path: &str) -> String {
    format!("formatted {path}\n")
}

fn rewrite(repo: &Path, base: &str, path: &str) -> Option<String> {
    rewrite_as(repo, base, path, &fixed(path))
}

fn rewrite_as(repo: &Path, base: &str, path: &str, content: &str) -> Option<String> {
    let current = std::process::Command::new("git")
        .args(["show", &format!("{base}:{path}")])
        .current_dir(repo)
        .output()
        .unwrap();
    if current.status.success() && current.stdout == content.as_bytes() {
        return None;
    }
    let scratch = tempfile::tempdir().unwrap();
    let index = scratch.path().join("index");
    let run = |args: &[&str], stdin: Option<&str>| -> String {
        use std::io::Write;
        let mut child = std::process::Command::new("git")
            .args(args)
            .current_dir(repo)
            .env("GIT_INDEX_FILE", &index)
            .env("GIT_AUTHOR_NAME", "fixer")
            .env("GIT_AUTHOR_EMAIL", "fixer@example.com")
            .env("GIT_COMMITTER_NAME", "fixer")
            .env("GIT_COMMITTER_EMAIL", "fixer@example.com")
            .stdin(std::process::Stdio::piped())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        if let Some(input) = stdin {
            child
                .stdin
                .take()
                .unwrap()
                .write_all(input.as_bytes())
                .unwrap();
        }
        let output = child.wait_with_output().unwrap();
        assert!(output.status.success(), "git {args:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    run(&["read-tree", base], None);
    let blob = run(&["hash-object", "-w", "--stdin"], Some(content));
    run(
        &[
            "update-index",
            "--add",
            "--cacheinfo",
            &format!("100644,{blob},{path}"),
        ],
        None,
    );
    let tree = run(&["write-tree"], None);
    Some(run(
        &["commit-tree", &tree, "-p", base, "-m", "fixer output"],
        None,
    ))
}

fn answered(
    request: &CellRequest,
    header: &str,
    generation: u64,
    tracked_modifications: Option<TrackedModificationEvidence>,
    mutation_delta: Option<cairn_common::executor_protocol::MutationDelta>,
) -> CellOutcome {
    let item = ProcessBatchItemOutcome {
        teardown: None,
        header: header.into(),
        body: String::new(),
        succeeded: true,
        suspended: false,
        images: Vec::new(),
        exit_code: Some(0),
        timed_out: false,
        started_at_unix_ms: 1,
        finished_at_unix_ms: 2,
        duration_ms: 1,
        peak_rss_bytes: None,
        cgroup_memory_peak_bytes: None,
        peak_process: None,
        cpu: None,
        granted_units: None,
        disk_delta_bytes: None,
        sandbox_denials: Vec::new(),
        tracked_modifications,
        environment_fingerprint: String::new(),
        verdict_platform: None,
        verdict_arch: None,
        toolchain_fingerprint: None,
        verdict_environment_hash: None,
        stop: None,
        build_jobs: None,
        unrecorded_cache_checkpoint: None,
        profile_refusal: None,
        withheld_login_provider: None,
        build_job_processes: None,
        operator_environment: None,
    };
    CellOutcome::Completed {
        request_id: request.request_id.clone(),
        attempt_id: request.attempt_id.clone(),
        exit_code: Some(0),
        output: serde_json::to_string(&[item]).unwrap(),
        timed_out: false,
        metadata: CellExecutionMeta {
            executor_protocol_version: None,
            warmth: None,
            load_context: None,
            executor_id: cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into(),
            executor_device_id: "local-device".into(),
            executor_connection_generation: generation,
            cell_id: "cell".into(),
            cell_epoch: 1,
            started_at_unix_ms: 1,
            finished_at_unix_ms: 2,
            duration_ms: Some(1),
            commands_exited_at_unix_ms: None,
            peak_rss_bytes: None,
            cgroup_memory_peak_bytes: None,
            peak_physical_footprint_bytes: None,
            peak_process: None,
            cpu: None,
            allocation: None,
            disk_delta_bytes: None,
            measurement_quality: None,
            environment_fingerprint: String::new(),
            verdict_platform: None,
            verdict_arch: None,
            verdict_environment_hash: None,
            sandbox: None,
            toolchain_fingerprint: None,
            containment: None,
            stop: None,
            cell_origin: None,
            checkout_commit: None,
            test_phase: None,
            build_job_processes: None,
            checkout_settlement: None,
        },
        mutation_delta: mutation_delta.map(Box::new),
        sandbox_denials: Vec::new(),
        tracked_modifications: None,
        node_scratch: None,
    }
}

#[derive(Debug)]
struct Grant {
    suite: String,
    policy: MutationPolicy,
    base_commit: String,
    request_id: String,
    items: usize,
}

fn connect_machine(
    orch: &Orchestrator,
    repo: &Path,
    grants_tx: mpsc::UnboundedSender<Grant>,
    release_held: Arc<tokio::sync::Notify>,
) -> tokio::task::JoinHandle<mpsc::UnboundedReceiver<ExecutorMessage>> {
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let fleet = orch.fleet.clone();
    let machine_repo = repo.to_path_buf();
    cairn_common::task::spawn(async move {
        let answer = |request: &CellRequest, outcome: CellOutcome| {
            fleet.handle_executor_message(
                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                generation,
                ExecutorMessage::Result {
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    outcome,
                },
            );
        };
        let mut verdicts = Vec::new();
        while verdicts.len() < VERDICTS.len() {
            match executor.recv().await {
                Some(ExecutorMessage::Offer { entry_id, .. }) => {
                    fleet.handle_executor_message(
                        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                Some(ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                }) => {
                    assert_eq!(
                        request.affinity_key, None,
                        "a check lane carries no affinity"
                    );
                    let suite = batch.items[0].header.clone();
                    grants_tx
                        .send(Grant {
                            suite: suite.clone(),
                            policy: request.mutation_policy.clone(),
                            base_commit: request.base_commit.clone(),
                            request_id: request.request_id.clone(),
                            items: batch.items.len(),
                        })
                        .unwrap();
                    let header = batch.items[0].header.clone();
                    if request.mutation_policy == MutationPolicy::AllowDelta {
                        let path = if suite == "fmt-a" { "a.txt" } else { "b.txt" };
                        let delta = rewrite(&machine_repo, &request.base_commit, path).map(
                            |delta_commit| cairn_common::executor_protocol::MutationDelta {
                                base_commit: request.base_commit.clone(),
                                delta_commit,
                                upload_receipt: None,
                            },
                        );
                        answer(
                            &request,
                            answered(&request, &header, generation, None, delta),
                        );
                    } else {
                        let tracked = (suite == UNDECLARED).then(|| TrackedModificationEvidence {
                            paths: vec!["a.txt".into()],
                            files_changed: 1,
                            lines_added: 1,
                            lines_deleted: 1,
                            index_restore_failure: None,
                        });
                        verdicts.push((
                            suite,
                            request.clone(),
                            answered(&request, &header, generation, tracked, None),
                        ));
                    }
                }
                Some(_) => continue,
                None => panic!("the wave's checks are offered to the colocated executor"),
            }
        }
        let mut held = None;
        for (suite, request, outcome) in verdicts {
            if suite == HELD {
                held = Some((request, outcome));
            } else {
                answer(&request, outcome);
            }
        }
        release_held.notified().await;
        let (request, outcome) = held.expect("beta was granted");
        answer(&request, outcome);
        executor
    })
}

async fn assert_superseded_summary_restart(orch: &Orchestrator, config_dir: &Path, bin: &str) {
    let db = &orch.db.local;
    db.execute(
        "UPDATE write_check_waves SET delivered=1 WHERE id='write:job:tool-use'",
        (),
    )
    .await
    .unwrap();
    let now = chrono::Utc::now().timestamp_millis();
    for (tool, offset) in [("summary-old", 1), ("summary-new", 2)] {
        db.execute(
            "INSERT INTO write_check_waves(id,project_id,job_id,run_id,tool_use_id,driven_by,
            snapshot_json,summary,completed,created_at_ms)
            SELECT ?1,project_id,job_id,run_id,?2,driven_by,snapshot_json,?3,1,?4
            FROM write_check_waves WHERE id='write:job:tool-use'",
            cairn_db::turso::params![
                format!("write:job:{tool}"),
                tool,
                format!("Checks: ✓ {tool}"),
                now + offset
            ],
        )
        .await
        .unwrap();
    }
    let first = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    first.fleet.enter_test_admission();
    let old = Arc::new(first.late_write_checks.open(JOB, "summary-old"));
    old.planned("old-commit");
    let newest = first.late_write_checks.open(JOB, "summary-new");
    newest.planned("new-commit");
    write_wave::deliver_late_write_check_summary(
        first.clone(),
        "run".into(),
        old.clone(),
        "Checks: ✓ summary-old".into(),
    )
    .await;
    assert_eq!(
        db.query_opt(
            "SELECT delivered FROM write_check_waves WHERE id='write:job:summary-old'",
            (),
            |row| Ok(row.get::<i64>(0)?)
        )
        .await
        .unwrap(),
        Some(0),
        "supersession is not a delivery receipt"
    );
    drop(old);
    drop(newest);
    drop(first);
    let second = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    second.fleet.enter_test_admission();
    write_wave::rearm_at_boot(&second).await;
    tokio::time::timeout(DEADLINE,async {
        loop {
            if db.query_opt("SELECT COUNT(*) FROM write_check_waves WHERE tool_use_id IN ('summary-old','summary-new') AND delivered=1",
                (),|row|Ok(row.get::<i64>(0)?)).await.unwrap()==Some(2) { break; }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }).await.expect("the newer durable summary receipts both waves");
    db.query_text(
        "SELECT content FROM messages WHERE id='reconcile:write-checks:job:summary-new'",
        (),
    )
    .await
    .unwrap()
    .unwrap();
    write_wave::rearm_at_boot(&second).await;
    assert_eq!(
        db.query_opt(
            "SELECT COUNT(*) FROM messages WHERE id LIKE 'reconcile:write-checks:job:summary-%'",
            (),
            |row| Ok(row.get::<i64>(0)?)
        )
        .await
        .unwrap(),
        Some(1),
        "restart delivers the newest summary once, retaining the folded notice"
    );
    db.execute(
        "UPDATE write_check_waves SET delivered=0,superseded=0,
        summary='Checks: ✗ fmt-a',verdicts_json='[[\"fmt-a\",false]]'
        WHERE tool_use_id='summary-old'",
        (),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE write_check_waves SET verdicts_json='[[\"fmt-a\",true]]'
        WHERE tool_use_id='summary-new'",
        (),
    )
    .await
    .unwrap();
    let third = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    third.fleet.enter_test_admission();
    write_wave::rearm_at_boot(&third).await;
    tokio::time::timeout(DEADLINE, async {
        loop {
            if db
                .query_opt(
                    "SELECT delivered FROM write_check_waves WHERE tool_use_id='summary-old'",
                    (),
                    |row| Ok(row.get::<i64>(0)?),
                )
                .await
                .unwrap()
                == Some(1)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the delivered newer pass suppresses the retained older failure");
    assert_eq!(
        db.query_opt(
            "SELECT COUNT(*) FROM messages WHERE id LIKE 'reconcile:write-checks:job:summary-%'",
            (),
            |row| Ok(row.get::<i64>(0)?)
        )
        .await
        .unwrap(),
        Some(1),
        "neither the delivered newer summary nor the covered older failure is sent again"
    );
}

async fn observations(db: &LocalDb) -> BTreeMap<String, (Vec<String>, String)> {
    db.read(|conn| {
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT check_name, commit_sha, output_tail FROM check_result_observations
                     ORDER BY ran_at",
                    (),
                )
                .await?;
            let mut found: BTreeMap<String, (Vec<String>, String)> = BTreeMap::new();
            while let Some(row) = rows.next().await? {
                let entry = found.entry(row.text(0)?).or_default();
                entry.0.push(row.text(1)?);
                entry.1 = row.text(2)?;
            }
            Ok::<_, cairn_core_base::storage::DbError>(found)
        })
    })
    .await
    .unwrap()
}

struct Project {
    _home: tempfile::TempDir,
    _project: tempfile::TempDir,
    config_dir: PathBuf,
    repo: PathBuf,
    cwd: String,
    sealed: String,
    orch: Orchestrator,
    run_context: RunContext,
    resolution: BranchResolution,
}

async fn project(bin: &str, job: &str, contract: &str) -> Project {
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = std::fs::canonicalize(project.path()).unwrap();
    init_project(&repo);
    let base = commit(
        &repo,
        &[
            (".cairn/config.yaml", contract),
            ("a.txt", "a\n"),
            ("b.txt", "b\n"),
        ],
        "declare the write checks",
    );
    git(&repo, &["checkout", "-q", "-b", BRANCH]);
    let sealed = commit(
        &repo,
        &[("a.txt", "unformatted a\n"), ("b.txt", "unformatted b\n")],
        "the write",
    );
    git(&repo, &["checkout", "-q", "main"]);

    let config_dir = home.path().to_path_buf();
    let coordinates = {
        let jj = cairn_core_base::jj::environment(bin, &config_dir);
        let (config_dir, repo) = (config_dir.clone(), repo.clone());
        tokio::task::spawn_blocking(move || {
            cairn_core_base::jj::coordinate_repository(&jj, &config_dir, &repo)
        })
        .await
        .unwrap()
        .unwrap()
    };
    let local = LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
        .await
        .unwrap();
    let cwd = repo.to_string_lossy().into_owned();
    local
        .execute(
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1)",
            (),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj','ws','P','p',?1,'main',1,1)",
            (cwd.as_str(),),
        )
        .await
        .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&local, "proj").await;
    local
        .execute(
            "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('issue','proj',7,'I','active','active','none',1,1)",
            (),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
               VALUES('exec','r','issue','proj','running',1,1)",
            (),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,created_at,updated_at)
               VALUES(?1,'proj','issue','exec','node','running','builder','builder',?2,1,1)",
            (job.to_string(), BRANCH.to_string()),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO runs(id, issue_id, project_id, job_id, status, created_at, updated_at)
               VALUES('run', 'issue', 'proj', ?1, 'live', 1, 1)",
            (job.to_string(),),
        )
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    orch.fleet.enter_test_admission();
    let run_context = RunContext {
        run_id: "run".into(),
        job_id: job.into(),
        exec_seq: Some(1),
        issue_id: Some("issue".into()),
        issue_number: Some(7),
        thread_id: None,
        project_id: "proj".into(),
        project_key: "p".into(),
        job_name: Some("builder".into()),
        agent_config_id: None,
    };
    let resolution = BranchResolution {
        project_id: "proj".into(),
        repository_path: coordinates,
        object_repository_path: repo.clone(),
        rev: BRANCH.into(),
        commit_id: sealed.clone(),
        default_commit_id: base,
        default_branch: "main".into(),
    };
    Project {
        _home: home,
        _project: project,
        config_dir,
        repo,
        cwd,
        sealed,
        orch,
        run_context,
        resolution,
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn fixers_chain_as_requests_and_each_verdict_is_its_own_request_recorded_as_it_settles() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let Project {
        _home,
        _project,
        config_dir,
        repo,
        cwd: repo_path,
        sealed,
        orch,
        run_context,
        resolution: sealed_resolution,
    } = project(&bin, JOB, &contract()).await;
    let mut orch = orch;

    let (grants_tx, mut grants) = mpsc::unbounded_channel::<Grant>();
    let release_held = Arc::new(tokio::sync::Notify::new());
    let mut machine = connect_machine(&orch, &repo, grants_tx.clone(), release_held.clone());

    let (progress, progress_seen) = tokio::sync::watch::channel(WaveProgress::default());
    let wave_orch = orch.clone();
    let claims = orch.lane_claims.open_wave(JOB);
    let ticket = orch.late_write_checks.open(JOB, "tool-use");
    let ceiling = Duration::from_secs(600);
    let guard = WriteChecksInFlightGuard::new(&orch, JOB);
    write_wave::crash_after_raw_for_test("write:job:tool-use");
    write_wave::crash_after_fold_for_test("write:job:tool-use");
    let replay_run = run_context.clone();
    let replay_resolution = sealed_resolution.clone();
    let replay_cwd = repo_path.clone();
    let wave = cairn_common::task::spawn(async move {
        await_write_check_wave(
            guard,
            InlineWaitBounds {
                start: ceiling,
                total: ceiling,
            },
            progress_seen,
            async move {
                run_write_checks_after_seal_inner(
                    &wave_orch,
                    Some(&run_context),
                    &repo_path,
                    Some(&sealed_resolution),
                    progress,
                    claims,
                    &ticket,
                )
                .await
            },
            |_late: String| std::future::ready(()),
        )
        .await
    });

    let first = tokio::time::timeout(DEADLINE, grants.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(first.suite, "fmt-a");
    let interrupted = tokio::time::timeout(DEADLINE, wave)
        .await
        .expect("the coordinator stops at the crash boundary")
        .unwrap();
    assert!(
        interrupted.is_some(),
        "the supervisor reports the interrupted wave"
    );
    assert_eq!(
        orch.db
            .local
            .query_opt(
                "SELECT completed FROM write_check_waves WHERE id='write:job:tool-use'",
                (),
                |row| Ok(row.get::<i64>(0)?)
            )
            .await
            .unwrap(),
        Some(0),
        "a lost coordinator has not completed its durable wave"
    );
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        sealed,
        "the first crash retained the delta before any branch fold"
    );
    machine.abort();
    assert!(machine.await.unwrap_err().is_cancelled());
    let first_request = orch
        .db
        .local
        .query_text(
            "SELECT id FROM check_requests WHERE consumer='write' AND suite='fmt-a'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    requests::forget_driver_for_test(&first_request);
    orch = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();
    orch.fleet.enter_test_admission();
    machine = connect_machine(&orch, &repo, grants_tx.clone(), release_held.clone());
    write_wave::crash_after_record_for_test("write:job:tool-use");
    let resume_orch = orch.clone();
    let resume_run = replay_run.clone();
    let resume_resolution = replay_resolution.clone();
    let resume_cwd = replay_cwd.clone();
    let wave = cairn_common::task::spawn(async move {
        let ticket = resume_orch.late_write_checks.open(JOB, "tool-use");
        let claims = resume_orch.lane_claims.open_wave(JOB);
        let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
        run_write_checks_after_seal_inner(
            &resume_orch,
            Some(&resume_run),
            &resume_cwd,
            Some(&resume_resolution),
            progress,
            claims,
            &ticket,
        )
        .await
    });
    assert!(
        tokio::time::timeout(DEADLINE, wave)
            .await
            .unwrap()
            .unwrap_err()
            .is_panic(),
        "the second runner stops after the fold checkpoint, before successor planning"
    );
    assert_eq!(
        observations(&orch.db.local).await.len(),
        0,
        "the fold checkpoint does not prematurely record a fixer verdict"
    );
    machine.abort();
    assert!(machine.await.unwrap_err().is_cancelled());
    requests::forget_driver_for_test(&first_request);
    orch = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();
    orch.fleet.enter_test_admission();
    machine = connect_machine(&orch, &repo, grants_tx.clone(), release_held.clone());
    let resume_orch = orch.clone();
    let resume_run = replay_run.clone();
    let resume_resolution = replay_resolution.clone();
    let resume_cwd = replay_cwd.clone();
    let wave = cairn_common::task::spawn(async move {
        let ticket = resume_orch.late_write_checks.open(JOB, "tool-use");
        let claims = resume_orch.lane_claims.open_wave(JOB);
        let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
        run_write_checks_after_seal_inner(
            &resume_orch,
            Some(&resume_run),
            &resume_cwd,
            Some(&resume_resolution),
            progress,
            claims,
            &ticket,
        )
        .await
    });
    let second = tokio::time::timeout(DEADLINE, grants.recv())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(second.suite, "fmt-b");
    assert!(
        tokio::time::timeout(DEADLINE, wave)
            .await
            .unwrap()
            .unwrap_err()
            .is_panic(),
        "the second runner stops after final observations, before verifier successors"
    );
    assert_eq!(
        observations(&orch.db.local).await.len(),
        2,
        "each fixer has one final-fold observation at the second crash"
    );
    machine.abort();
    assert!(machine.await.unwrap_err().is_cancelled());
    orch = Orchestrator::builder(
        orch.db.clone(),
        Arc::new(TestServicesBuilder::new().build()),
        config_dir.clone(),
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.clone())
    .build();
    orch.fleet.enter_test_admission();
    machine = connect_machine(&orch, &repo, grants_tx, release_held.clone());
    let resume_orch = orch.clone();
    let resume_run = replay_run.clone();
    let resume_resolution = replay_resolution.clone();
    let resume_cwd = replay_cwd.clone();
    let wave = cairn_common::task::spawn(async move {
        let ticket = resume_orch.late_write_checks.open(JOB, "tool-use");
        let claims = resume_orch.lane_claims.open_wave(JOB);
        let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
        run_write_checks_after_seal_inner(
            &resume_orch,
            Some(&resume_run),
            &resume_cwd,
            Some(&resume_resolution),
            progress,
            claims,
            &ticket,
        )
        .await
    });
    let mut seen = vec![first, second];
    for _ in 2..2 + VERDICTS.len() {
        let grant = tokio::time::timeout(DEADLINE, grants.recv())
            .await
            .unwrap_or_else(|_| panic!("every request is granted while beta is held; saw {seen:?}"))
            .expect("the machine reports its grants");
        seen.push(grant);
    }
    for grant in &seen {
        assert_eq!(grant.items, 1, "one suite, one batch item: {grant:?}");
    }
    let [fmt_a, fmt_b, verdict_grants @ ..] = seen.as_slice() else {
        unreachable!()
    };
    assert_eq!(
        (
            fmt_a.suite.as_str(),
            &fmt_a.policy,
            fmt_a.base_commit.as_str()
        ),
        ("fmt-a", &MutationPolicy::AllowDelta, sealed.as_str()),
        "the first fixer runs on the sealed commit"
    );
    assert_eq!(
        (fmt_b.suite.as_str(), &fmt_b.policy),
        ("fmt-b", &MutationPolicy::AllowDelta)
    );
    let fold_a = fmt_b.base_commit.clone();
    assert_ne!(fold_a, sealed, "the second fixer runs on the first's fold");
    assert_eq!(
        git_stdout(&repo, &["show", &format!("{fold_a}:a.txt")]),
        fixed("a.txt").trim(),
        "and sees its rewrite"
    );
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("{fold_a}^")]),
        sealed,
        "fmt-a's fold is a commit of its own on the sealed commit"
    );

    let fold_b = verdict_grants[0].base_commit.clone();
    assert_eq!(
        verdict_grants
            .iter()
            .map(|grant| grant.suite.as_str())
            .collect::<BTreeSet<_>>(),
        VERDICTS.into_iter().collect::<BTreeSet<_>>()
    );
    for grant in verdict_grants {
        assert_eq!(grant.policy, MutationPolicy::PureVerdict, "{grant:?}");
        assert_eq!(
            grant.base_commit, fold_b,
            "every verdict is about the tree that lands"
        );
    }
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("{fold_b}^")]),
        fold_a,
        "fmt-b's fold is a commit of its own on fmt-a's"
    );
    assert_eq!(
        seen.iter()
            .map(|grant| grant.request_id.as_str())
            .collect::<BTreeSet<_>>()
            .len(),
        seen.len(),
        "distinct requests: {seen:?}"
    );

    let db = orch.db.local.clone();
    let answered = tokio::time::timeout(DEADLINE, async {
        loop {
            let found = observations(&db).await;
            if found.contains_key("alpha") && found.contains_key(UNDECLARED) {
                break found;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("each answered verdict is recorded as its own request settles");
    assert!(
        !answered.contains_key(HELD),
        "beta has no verdict while its result is held: {answered:?}"
    );
    assert!(!wave.is_finished(), "the wave waits for beta");

    write_wave::rearm_at_boot(&orch).await;
    write_wave::rearm_at_boot(&orch).await;
    assert!(!wave.is_finished());
    release_held.notify_one();
    let summary = tokio::time::timeout(DEADLINE, wave)
        .await
        .expect("the wave finishes once beta settles")
        .unwrap()
        .expect("the wave answers with a summary");
    let _executor = machine.await.unwrap();
    assert!(
        grants.try_recv().is_err(),
        "no check ran twice: neither fold invalidated the other fixer"
    );

    let recorded = observations(&db).await;
    for name in ["fmt-a", "fmt-b", "alpha", "beta", "gamma"] {
        let (commits, _) = recorded
            .get(name)
            .unwrap_or_else(|| panic!("{name} is recorded: {recorded:?}"));
        assert_eq!(commits, &vec![fold_b.clone()], "{name}");
    }
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        fold_b,
        "two folds, and no third for gamma's undeclared rewrite"
    );
    for path in ["a.txt", "b.txt"] {
        assert_eq!(
            git_stdout(&repo, &["show", &format!("{fold_b}:{path}")]),
            fixed(path).trim()
        );
    }
    assert!(
        summary.contains(&format!(
            "fixed, {}, {}; 2 files",
            &fold_a[..12],
            &fold_b[..12]
        )),
        "{summary}"
    );
    for verdict in VERDICTS {
        assert!(
            summary.contains(&format!("\u{2713} {verdict}")),
            "{summary}"
        );
    }

    let (_, gamma_tail) = &recorded[UNDECLARED];
    assert!(
        gamma_tail.contains("note: check modified tracked paths: a.txt")
            && gamma_tail.contains("changes were discarded"),
        "{gamma_tail}"
    );
    let row_ids = db
        .query_all(
            "SELECT id FROM check_requests WHERE consumer='write' ORDER BY id",
            (),
            |row| Ok(row.get::<String>(0)?),
        )
        .await
        .unwrap();
    assert_eq!(row_ids.len(), 5);
    db.execute(
        "UPDATE write_check_waves SET snapshot_json=json_set(snapshot_json,
        '$.run.project_id','historical-project','$.run.job_id','historical-job',
        '$.run.run_id','historical-run','$.logical.project_id','historical-project')
        WHERE id='write:job:tool-use'",
        (),
    )
    .await
    .unwrap();
    let mut moved_resolution = replay_resolution;
    moved_resolution.commit_id = fold_b.clone();
    let ticket = orch.late_write_checks.open(JOB, "tool-use");
    let claims = orch.lane_claims.open_wave(JOB);
    let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
    let replay = tokio::time::timeout(
        DEADLINE,
        run_write_checks_after_seal_inner(
            &orch,
            Some(&replay_run),
            &replay_cwd,
            Some(&moved_resolution),
            progress,
            claims,
            &ticket,
        ),
    )
    .await
    .expect("replay joins the settled original lanes");
    assert!(replay
        .as_deref()
        .is_some_and(|summary| summary.contains(&fold_a[..12]) && summary.contains(&fold_b[..12])));
    assert_eq!(
        observations(&db).await,
        recorded,
        "replay records no second verdict"
    );
    assert_eq!(
        db.query_all(
            "SELECT id FROM check_requests WHERE consumer='write' ORDER BY id",
            (),
            |row| Ok(row.get::<String>(0)?)
        )
        .await
        .unwrap(),
        row_ids,
        "replay files no second lane"
    );
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        fold_b,
        "replay folds neither delta twice"
    );
    assert!(grants.try_recv().is_err(), "replay executes nothing");
    let stored = db
        .query_text(
            "SELECT summary FROM write_check_waves WHERE id=?1",
            ("write:job:tool-use".to_string(),),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(Some(stored), replay);
    drop(ticket);
    // WHY: Capture the context before delivery compacts it so the simulated crash can restore the raw delta.
    let first_context =
        cairn_db::storage::check_request_payloads::read_context(&db, &first_request)
            .await
            .unwrap()
            .unwrap();
    let digest = db
        .query_text(
            "SELECT json_extract(snapshot_json,'$.planned.transport_ref') FROM write_check_waves
             WHERE id='write:job:tool-use'",
            (),
        )
        .await
        .unwrap()
        .unwrap();
    let transport = check_transports::load(&db, &replay_run.project_id, &digest)
        .await
        .unwrap();
    assert_superseded_summary_restart(&orch, &config_dir, &bin).await;
    let recorded = observations(&db).await;

    db.execute("UPDATE jobs SET status='cancelled' WHERE id='job'", ())
        .await
        .unwrap();
    db.execute("UPDATE write_check_waves SET completed=0,delivered=0,summary=NULL,
        snapshot_json=json_set(snapshot_json,'$.planned.transport_ref',?1) WHERE id='write:job:tool-use'",
        (digest.clone(),)).await.unwrap();
    let payload = check_transports::TransportPayload::encode(&transport);
    let (project, request) = (replay_run.project_id.clone(), first_request.clone());
    db.write(move |conn| {
        let (project, request, payload) = (project.clone(), request.clone(), payload.clone());
        Box::pin(async move {
            for (kind, owner) in [
                (check_transports::OwnerKind::Wave, "write:job:tool-use"),
                (check_transports::OwnerKind::Request, request.as_str()),
            ] {
                check_transports::attach(conn, &project, kind, owner, 0, &payload, 1).await?;
            }
            Ok(())
        })
    })
    .await
    .unwrap();
    db.execute(
        "DELETE FROM check_request_payloads WHERE request_id=?1",
        (first_request.clone(),),
    )
    .await
    .unwrap();
    db.execute(
        "UPDATE check_requests SET state='running',observation_id=NULL WHERE id=?1",
        (first_request.clone(),),
    )
    .await
    .unwrap();
    let mut reopened: serde_json::Value = serde_json::from_str(&first_context).unwrap();
    reopened["recorded"] = false.into();
    for slot in ["final_recording", "terminal", "fold"] {
        reopened[slot] = serde_json::Value::Null;
    }
    reopened["write_lane"]["transport_ref"] = digest.into();
    requests::testing::put_payload(&db, &first_request, "context", &reopened.to_string()).await;
    // WHY: The raw reopen bypasses the job's stored open-request count.
    cairn_db::stored_status::jobs::seed_from_sources_for_test(&db)
        .await
        .unwrap();
    requests::forget_driver_for_test(&first_request);
    let ticket = orch.late_write_checks.open(JOB, "tool-use");
    let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
    let retired = tokio::time::timeout(
        DEADLINE,
        run_write_checks_after_seal_inner(
            &orch,
            Some(&replay_run),
            &replay_cwd,
            Some(&moved_resolution),
            progress,
            orch.lane_claims.open_wave(JOB),
            &ticket,
        ),
    )
    .await
    .expect("retirement is terminal, not an endless publication retry")
    .unwrap();
    assert!(
        retired.contains("job retired before the fold's outcome was recorded; not determined"),
        "{retired}"
    );
    let evidence = db
        .query_text(
            "SELECT evidence FROM check_requests WHERE id=?1",
            (first_request,),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(
        evidence.contains("job retired before the fold's outcome was recorded; not determined"),
        "{evidence}"
    );
    assert_eq!(
        git_stdout(&repo, &["rev-parse", &format!("refs/heads/{BRANCH}")]),
        fold_b,
        "nothing is published after retirement"
    );
    assert_eq!(
        observations(&db).await,
        recorded,
        "retirement fabricates no final observation"
    );
    assert!(
        grants.try_recv().is_err(),
        "retirement grants no replacement execution"
    );
}

fn one_fixer_contract() -> String {
    "checks:\n  fmt-a:\n    command: fix a.txt\n    when: write\n    fixes: true\n    verdictPlatforms: []\n    impact:\n      - a.txt\n"
        .into()
}

fn answer_fixers(
    orch: &Orchestrator,
    delta: impl Fn(&CellRequest, u64) -> Option<cairn_common::executor_protocol::MutationDelta>
        + Send
        + 'static,
) -> tokio::task::JoinHandle<()> {
    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let fleet = orch.fleet.clone();
    cairn_common::task::spawn(async move {
        while let Some(message) = executor.recv().await {
            match message {
                ExecutorMessage::Offer { entry_id, .. } => {
                    fleet.handle_executor_message(
                        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Claim { entry_id },
                    );
                }
                ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                } => {
                    let outcome = answered(
                        &request,
                        &batch.items[0].header,
                        generation,
                        None,
                        delta(&request, generation),
                    );
                    fleet.handle_executor_message(
                        cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                        generation,
                        ExecutorMessage::Result {
                            request_id: request.request_id.clone(),
                            attempt_id: request.attempt_id.clone(),
                            outcome,
                        },
                    );
                }
                _ => {}
            }
        }
    })
}

async fn run_wave(project: &Project) -> Option<String> {
    let job = project.run_context.job_id.as_str();
    let ticket = project.orch.late_write_checks.open(job, "tool-use");
    let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
    tokio::time::timeout(
        DEADLINE,
        run_write_checks_after_seal_inner(
            &project.orch,
            Some(&project.run_context),
            &project.cwd,
            Some(&project.resolution),
            progress,
            project.orch.lane_claims.open_wave(job),
            &ticket,
        ),
    )
    .await
    .expect("the wave finishes: a fold publication is never retried forever")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn the_impact_slice_request_and_wave_cite_one_observation() {
    let Some(bin) = jj_bin() else { return };
    let project = project(&bin, "slice-job",
        "checks:\n  slice:\n    command: test -f a.txt\n    when: write\n    tree: impact\n    baseRelative: true\n    impact: [a.txt]\n"
    ).await;
    let summary = run_wave(&project).await.expect("wave summary");
    let db = &project.orch.db.local;
    let count = db
        .query_opt(
            "SELECT COUNT(*) FROM check_result_observations WHERE check_name='slice'",
            (),
            |row| row.get::<i64>(0).map_err(Into::into),
        )
        .await
        .unwrap();
    assert_eq!(count, Some(1), "{summary}");
    let number = db
        .query_opt(
            "SELECT o.number FROM check_result_observations o
           JOIN check_requests q ON q.id=o.run_id AND q.observation_id=o.id
           JOIN check_result_commit_aliases a ON a.source_observation_id=o.id
           JOIN check_result_cache c ON c.source_observation_id=o.id
          WHERE o.check_name='slice' AND o.verdict='passed' AND o.cadence='write'
            AND o.executor_slot_id='impact-slice'",
            (),
            |row| row.get::<i64>(0).map_err(Into::into),
        )
        .await
        .unwrap()
        .expect("request, alias and cache cite the slice pass");
    assert!(
        summary.contains(&format!("check-observations/{number}")),
        "{summary}"
    );
}

fn branch_head(project: &Project) -> String {
    git_stdout(
        &project.repo,
        &["rev-parse", &format!("refs/heads/{BRANCH}")],
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_fold_whose_upload_receipt_is_spent_is_refused_once_and_the_wave_finishes() {
    let Some(bin) = jj_bin() else {
        return;
    };
    const SPENT_JOB: &str = "spent-receipt-job";
    let project = project(&bin, SPENT_JOB, &one_fixer_contract()).await;
    let repo = project.repo.clone();
    let machine = answer_fixers(&project.orch, move |request, generation| {
        let delta_commit = rewrite(&repo, &request.base_commit, "a.txt")?;
        Some(cairn_common::executor_protocol::MutationDelta {
            base_commit: request.base_commit.clone(),
            delta_commit: delta_commit.clone(),
            upload_receipt: Some(cairn_common::executor_protocol::DeltaUploadReceipt {
                receipt_id: "never-staged".into(),
                coordinate: cairn_common::executor_protocol::ObjectTransferCoordinate {
                    repository: request.repository.identity(),
                    request_id: request.request_id.clone(),
                    attempt_id: request.attempt_id.clone(),
                    executor_id: cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID.into(),
                    connection_generation: generation,
                },
                base_commit: request.base_commit.clone(),
                delta_commit,
                content_hash: "0".repeat(64),
                pack_checksum: "0".repeat(64),
            }),
        })
    });
    write_wave::count_fold_attempts_for_test(SPENT_JOB, 0);

    let summary = run_wave(&project)
        .await
        .expect("the refusal is the summary");
    machine.abort();

    assert_eq!(
        write_wave::take_fold_attempts_for_test(SPENT_JOB),
        1,
        "a spent receipt is refused, not retried"
    );
    assert!(
        summary.contains("fmt-a's fix was not published")
            && summary.contains("managed delta receipt is expired or stale")
            && summary.contains("run the `fmt-a` check's command"),
        "{summary}"
    );
    assert_eq!(branch_head(&project), project.sealed, "nothing landed");
    let fold = project
        .orch
        .db
        .local
        .query_text(
            "SELECT p.payload_json FROM check_requests r JOIN check_request_payloads p ON p.request_id=r.id
             WHERE r.consumer='write' AND r.suite='fmt-a' AND p.slot='fold'",
            (),
        )
        .await
        .unwrap()
        .expect("the refusal is recorded as the fold's outcome");
    assert!(
        fold.contains("managed delta receipt is expired or stale"),
        "{fold}"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_fold_retries_a_storage_failure_and_lands_once_it_clears() {
    let Some(bin) = jj_bin() else {
        return;
    };
    const STORAGE_JOB: &str = "storage-retry-job";
    let project = project(&bin, STORAGE_JOB, &one_fixer_contract()).await;
    let repo = project.repo.clone();
    let machine = answer_fixers(&project.orch, move |request, _| {
        rewrite(&repo, &request.base_commit, "a.txt").map(|delta_commit| {
            cairn_common::executor_protocol::MutationDelta {
                base_commit: request.base_commit.clone(),
                delta_commit,
                upload_receipt: None,
            }
        })
    });
    write_wave::count_fold_attempts_for_test(STORAGE_JOB, 2);

    let summary = run_wave(&project).await.expect("the wave answers");
    machine.abort();

    assert_eq!(
        write_wave::take_fold_attempts_for_test(STORAGE_JOB),
        3,
        "two storage failures, then the landing"
    );
    let head = branch_head(&project);
    assert_eq!(
        git_stdout(&project.repo, &["rev-parse", &format!("{head}^")]),
        project.sealed,
        "the fix is one commit on the sealed write"
    );
    assert_eq!(
        git_stdout(&project.repo, &["show", &format!("{head}:a.txt")]),
        fixed("a.txt").trim()
    );
    assert!(summary.contains(&head[..12]), "{summary}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_fix_withheld_for_a_pending_conflict_fails_the_commit_it_did_not_fix() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let project = project(&bin, "withheld-job", &one_fixer_contract()).await;
    let db = &project.orch.db.local;
    db.execute_script(format!(
        "INSERT INTO jj_reconcile_intents
           (id,project_id,store_path,target_branch,destination_commit,status,created_at,updated_at)
         VALUES ('intent','proj','/store','main','dest','completed',1,1);
         INSERT INTO jj_reconcile_items
           (intent_id,bookmark,status,updated_at,resolution_state,diagnostic_version)
         VALUES ('intent','{BRANCH}','completed',1,'open',1);
         INSERT INTO jj_reconcile_incoming_files
           (intent_id,bookmark,path,status,classification)
         VALUES ('intent','{BRANCH}','a.txt','modified','conflicting');"
    ))
    .await
    .unwrap();
    let repo = project.repo.clone();
    let machine = answer_fixers(&project.orch, move |request, _| {
        rewrite(&repo, &request.base_commit, "a.txt").map(|delta_commit| {
            cairn_common::executor_protocol::MutationDelta {
                base_commit: request.base_commit.clone(),
                delta_commit,
                upload_receipt: None,
            }
        })
    });

    let summary = run_wave(&project).await.expect("the wave answers");
    machine.abort();

    assert_eq!(branch_head(&project), project.sealed, "nothing folded");
    assert!(
        summary.contains("\u{2717} fmt-a") && summary.contains("fix skipped for `a.txt`"),
        "{summary}"
    );
    let rows = db
        .query_all(
            "SELECT commit_sha,verdict,reusable,output_tail FROM check_result_observations
              WHERE check_name='fmt-a'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?, row.text(3)?)),
        )
        .await
        .unwrap();
    let [(commit, verdict, reusable, tail)] = rows.as_slice() else {
        panic!("one observation: {rows:?}");
    };
    assert_eq!(
        (commit, verdict.as_str(), *reusable),
        (&project.sealed, "failed", 0)
    );
    assert!(
        tail.contains("changed `a.txt`") && tail.contains("pending rebase conflict"),
        "{tail}"
    );
}
