//! Write-check stack headroom. The colocated machine's passed-batch answer
//! these tests grant is shared from `checks/requests.rs`' `testing` fixtures.

pub(super) use super::requests::testing::passed_batch;
use super::*;
use crate::runs::branch::BranchResolution;
use crate::stack_headroom::within_budget;
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_core_base::db::DbState;
use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::SearchIndex;
use tokio::sync::mpsc;

pub(super) fn commit(repo: &Path, files: &[(&str, &str)], message: &str) -> String {
    for (path, content) in files {
        let path = repo.join(path);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, content).unwrap();
    }
    git(repo, &["add", "-A"]);
    git(repo, &["commit", "-q", "-m", message]);
    git_stdout(repo, &["rev-parse", "HEAD"])
}

/// One `when: write` gate check on a sealed write, placed on an attached
/// colocated executor that claims it and answers it passed. The wave is
/// the product's own: [`await_write_check_wave`] spawning
/// [`run_write_checks_after_seal_inner`], with ceilings far above anything
/// the wave needs, so the call returns when the wave settles and never at
/// a bound. The verdict is asserted by name, so a fixture that planned or
/// placed nothing fails rather than passing for want of a deep path.
#[test]
#[serial_test::serial(jj)]
fn a_write_check_submission_fits_in_half_a_default_stack() {
    let Some(bin) = jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let base = commit(
        &repo,
        &[(
            ".cairn/config.yaml",
            "checks:\n  smoke:\n    command: test -f README.md\n    when: write\n    policy: gate\n    impact:\n      - \"**\"\n",
        )],
        "declare smoke",
    );
    git(&repo, &["checkout", "-q", "-b", "agent/feature"]);
    let sealed = commit(&repo, &[("README.md", "present\n")], "the write");

    within_budget("write-check submission", move || {
        submission(bin, home, repo, base, sealed)
    });
}

pub(super) fn assert_state(name: &str, limit: usize, future: &impl std::future::Future) {
    let bytes = std::mem::size_of_val(future);
    assert!(
        bytes <= limit,
        "{name} holds {bytes} bytes of future state (limit {limit})"
    );
}

#[test]
fn fixture_future_stays_small() {
    // Linux debug: 16,464 bytes with the entry and wave assertions in place.
    const FIXTURE_STATE: usize = 16_896;
    let home = tempfile::tempdir().unwrap();
    let path = home.path().to_path_buf();
    assert_state(
        "write-check fixture",
        FIXTURE_STATE,
        &submission("jj".into(), home, path, "base".into(), "sealed".into()),
    );
}

#[inline(never)]
fn check_driver_state(orch: &Orchestrator, run: &RunContext, cwd: &str, sealed: &BranchResolution) {
    // Linux debug: 37,544 bytes for the raw driver; 88/96 for config entry.
    const DRIVER_STATE: usize = 38 * 1024;
    const CONFIG_ENTRY_STATE: usize = 128;
    let (progress, _) = tokio::sync::watch::channel(WaveProgress::default());
    let ticket = orch.late_write_checks.open("job", "size-only");
    let claims = orch.lane_claims.open_wave("size-only");
    assert_state(
        "drive_write_wave",
        DRIVER_STATE,
        &write_wave::drive_write_wave(
            orch,
            Some(run),
            cwd,
            Some(sealed),
            progress,
            claims,
            &ticket,
            None,
            None,
        ),
    );
    let repo = &sealed.object_repository_path;
    let db = &orch.db.local;
    let revision =
        cairn_config::project_source::ConfigRevision::InTreeCommit(sealed.commit_id.clone());
    assert_state(
        "load_write_cadence_checks_contract",
        CONFIG_ENTRY_STATE,
        &load_write_cadence_checks_contract(db, repo, &run.project_id, repo, &sealed.commit_id),
    );
    assert_state(
        "load_checks_contract_at_revision",
        CONFIG_ENTRY_STATE,
        &load_checks_contract_at_revision(
            db,
            repo,
            &run.project_id,
            repo,
            &sealed.commit_id,
            &revision,
        ),
    );
}

async fn submission(
    bin: String,
    home: tempfile::TempDir,
    repo: PathBuf,
    base: String,
    sealed: String,
) {
    let config_dir = home.path().to_path_buf();
    let coordinates = {
        let jj = cairn_core_base::jj::environment(&bin, &config_dir);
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
    let repo_path = repo.to_string_lossy().into_owned();
    for statement in [
            "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('ws','w',1,1)",
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at)
                 VALUES ('proj','ws','P','p',?1,'main',1,1)",
            "INSERT INTO jobs(id, project_id, branch, status, created_at, updated_at)
                 VALUES ('job','proj','agent/feature','running',1,1)",
            "INSERT INTO runs(id, project_id, job_id, created_at, updated_at)
                 VALUES ('run','proj','job',1,1)",
        ] {
            if statement.contains("?1") {
                local.execute(statement, (repo_path.as_str(),)).await.unwrap();
            } else {
                local.execute(statement, ()).await.unwrap();
            }
        }
    crate::projects::library_trust::trust_for_test(&local, "proj").await;
    let search = Arc::new(SearchIndex::open_or_create(config_dir.join("search")).unwrap());
    let orch = Arc::new(
        Orchestrator::builder(
            Arc::new(DbState::new(Arc::new(local), search)),
            Arc::new(TestServicesBuilder::new().build()),
            config_dir.clone(),
            crate::surface_testing::surface_ports(),
        )
        .fixture_compute_budgets()
        .jj_binary_path(bin.clone())
        .build(),
    );

    let (sender, mut executor) = mpsc::unbounded_channel();
    let generation = orch.fleet.attach_announced_executor(sender);
    let fleet = orch.fleet.clone();
    let machine = cairn_common::task::spawn(async move {
        let entry_id = loop {
            match executor.recv().await {
                Some(ExecutorMessage::Offer { entry_id, .. }) => break entry_id,
                Some(_) => continue,
                None => panic!("the write cell is offered to the colocated executor"),
            }
        };
        fleet.handle_executor_message(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Claim { entry_id },
        );
        let (request, batch) = loop {
            match executor.recv().await {
                Some(ExecutorMessage::Granted {
                    request,
                    batch: Some(batch),
                    ..
                }) => break (request, batch),
                Some(_) => continue,
                None => panic!("the claimed write cell is granted with its batch"),
            }
        };
        assert_eq!(batch.items.len(), 1, "one check, one batch item");
        let outcome = passed_batch(&request, &batch.items[0].header, generation);
        fleet.handle_executor_message(
            crate::fleet::COLOCATED_EXECUTOR_ID,
            generation,
            ExecutorMessage::Result {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                outcome,
            },
        );
    });

    let run_context = RunContext {
        run_id: "run".into(),
        job_id: "job".into(),
        exec_seq: Some(1),
        issue_id: None,
        issue_number: None,
        thread_id: None,
        project_id: "proj".into(),
        project_key: "p".into(),
        job_name: Some("builder".into()),
        agent_config_id: None,
    };
    let sealed_resolution = BranchResolution {
        project_id: "proj".into(),
        repository_path: coordinates,
        object_repository_path: repo.clone(),
        rev: "agent/feature".into(),
        commit_id: sealed,
        default_commit_id: base,
        default_branch: "main".into(),
    };
    let (progress, progress_seen) = tokio::sync::watch::channel(WaveProgress::default());
    let wave_orch = orch.clone();
    let claims = orch.lane_claims.open_wave("job");
    let ticket = orch.late_write_checks.open("job", "tool-use");
    let ceiling = std::time::Duration::from_secs(600);
    check_driver_state(&orch, &run_context, &repo_path, &sealed_resolution);
    // Linux debug: 3,080 bytes for the wave and 5,136 for the inline wait.
    const WAVE_STATE: usize = 3328;
    const INLINE_WAIT_STATE: usize = 5376;
    let wave = async move {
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
    };
    assert_state("write-check wave", WAVE_STATE, &wave);
    let entry = await_write_check_wave(
        WriteChecksInFlightGuard::new(&orch, "job"),
        InlineWaitBounds {
            start: ceiling,
            total: ceiling,
        },
        progress_seen,
        wave,
        |_late: String| std::future::ready(()),
    );
    assert_state("await_write_check_wave", INLINE_WAIT_STATE, &entry);
    let summary = entry.await.expect("the wave answers with a summary");
    assert!(
        summary.contains("\u{2713} smoke"),
        "the write check was placed, run, and answered passed: {summary}"
    );
    machine.await.unwrap();
}
