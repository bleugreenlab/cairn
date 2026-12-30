use super::*;
use crate::actions::default_landing::{land_request_commit, RequestCheckout, RequestLandingError};
use crate::actions::landing_record::{
    begin_landing_publication, journal_publication_outcome, Publication, PublicationOutcome,
};
use cairn_core::internal::orchestrator::landing::request_branch::{
    discard_request_branch, retire_request_branch,
};

const PROJECT: &str = "proj-1";

async fn real_git_fixture(bin: &str) -> MergeFixture {
    setup_clean_merge_with_git(bin, cairn_core_base::services::RealGitClient).await
}

fn request_delta(
    fx: &MergeFixture,
    request_id: &str,
    base: &str,
    files: &[(&str, &str)],
) -> (
    cairn_common::executor_protocol::CellRequest,
    cairn_common::executor_protocol::MutationDelta,
) {
    let repo = fx._proj.path();
    let index = tempfile::tempdir().unwrap();
    let index = index.path().join("index");
    let plumb = |args: &[&str], input: Option<&str>| -> String {
        use std::io::Write as _;
        let mut child = cairn_core::internal::env::git()
            .args(args)
            .env("GIT_INDEX_FILE", &index)
            .current_dir(repo)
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
    plumb(&["read-tree", base], None);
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
    let commit = plumb(
        &["commit-tree", &tree, "-p", base, "-m", "command output"],
        None,
    );
    let request = cairn_common::executor_protocol::CellRequest {
        request_id: request_id.into(),
        attempt_id: format!("{request_id}-cell"),
        project_id: PROJECT.into(),
        repository: cairn_common::executor_protocol::RepositoryLocator::ColocatedPath {
            project_id: PROJECT.into(),
            repository_id: "repository".into(),
            absolute_path: repo.to_string_lossy().into_owned(),
        },
        base_commit: base.to_string(),
        command: "bun run bumpver --files-only 1.2.3".into(),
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
        requesting_job_id: None,
        affinity_key: None,
        executor: None,
        pinned_executor_id: None,
        placement_mobility: Default::default(),
        verdict_platforms: Vec::new(),
        cross_verdict_targets: Vec::new(),
        avoided_executor_ids: Vec::new(),
        project_requirements: Default::default(),
        sealed_workspace_check: None,
        command_resource_identity: None,
        resource_reservation: Default::default(),
        learned_estimate: None,
        scratch_sync: None,
        pin_basis: None,
        explicit_executor_name: None,
        resident_executor_id: None,
        home_affinity: None,
        publication: None,
        project_caches: None,
        required_peer_features: Vec::new(),
        fenced_spawn: false,
    };
    let delta = cairn_common::executor_protocol::MutationDelta {
        base_commit: base.to_string(),
        delta_commit: commit,
        upload_receipt: None,
    };
    (request, delta)
}

fn sealed_message(attempt: &str) -> String {
    format!(
        "Bump version to 1.2.3\n\nCairn-Request-Act: act-digest\n{}",
        cairn_core_base::jj::request_attempt_trailer(attempt)
    )
}

fn admits_version(path: &str) -> bool {
    path == "VERSION"
}

async fn seal(
    fx: &MergeFixture,
    request_id: &str,
    branch: &str,
    message: &str,
    files: &[(&str, &str)],
) -> Result<cairn_core::runs::publication::SealedRequestCommit, String> {
    let tip = cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
        .unwrap()
        .unwrap();
    let (request, delta) = request_delta(fx, request_id, &tip, files);
    cairn_core::runs::publication::seal_request_delta(
        &fx.orch,
        &fx.store,
        &request,
        &delta,
        branch,
        message,
        &admits_version,
    )
    .await
    .map_err(|refusal| refusal.to_string())
}

async fn count(fx: &MergeFixture, sql: &str, value: &str) -> i64 {
    fx.orch
        .db
        .local
        .query_opt_i64(sql, params![value])
        .await
        .unwrap()
        .unwrap_or_default()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn a_request_commit_seals_at_the_tip_lands_exactly_and_reseals_when_the_tip_moves() {
    let Some(bin) = jj_bin() else { return };
    let fx = real_git_fixture(&bin).await;
    let repo_path = fx._proj.path().to_string_lossy().into_owned();
    let attempt = "att-spike-c-land";
    let branch = cairn_core_base::jj::request_branch(attempt);
    let bookmark = |name: &str| cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, name);
    let rows_before = (
        count(&fx, "SELECT COUNT(*) FROM merge_requests WHERE ?1 = ?1", "").await,
        count(&fx, "SELECT COUNT(*) FROM jobs WHERE ?1 = ?1", "").await,
    );

    let empty = seal(
        &fx,
        "req-empty",
        &branch,
        &sealed_message(attempt),
        &[("seed.rs", "base\n")],
    )
    .await
    .unwrap_err();
    assert!(empty.contains("changed nothing"), "{empty}");
    let outside = seal(
        &fx,
        "req-outside",
        &branch,
        &sealed_message(attempt),
        &[("VERSION", "1.2.3\n"), ("other.rs", "x\n")],
    )
    .await
    .unwrap_err();
    assert!(outside.contains("other.rs"), "{outside}");
    assert_eq!(bookmark(&branch), None, "a refused seal keeps no branch");

    let tip = bookmark("main").unwrap();
    let first = seal(
        &fx,
        "req-1",
        &branch,
        &sealed_message(attempt),
        &[("VERSION", "1.2.3\n")],
    )
    .await
    .expect("a request delta seals on a fresh request branch");
    assert_eq!(first.base, tip);
    assert_eq!(parents_of(&fx, &first.commit), vec![tip.clone()]);
    assert_eq!(bookmark(&branch).as_deref(), Some(first.commit.as_str()));
    let message = git_stdout(
        fx._proj.path(),
        &["log", "-1", "--format=%B", &first.commit],
    );
    assert!(
        message.contains(&cairn_core_base::jj::request_attempt_trailer(attempt)),
        "{message}"
    );
    assert_eq!(
        git_stdout(
            fx._proj.path(),
            &["log", "-1", "--format=%an", &first.commit]
        ),
        cairn_vcs::MANAGED_IDENTITY_NAME
    );
    let refused = cairn_core::internal::orchestrator::base_advance::preparation::prepare_branch(
        &fx.orch,
        cairn_core::internal::orchestrator::base_advance::preparation::PreparationRequest::new(
            PROJECT,
            branch.as_str(),
            None,
            cairn_core::internal::orchestrator::base_advance::preparation::PreparationPurpose::OwnerMerge,
        ),
    )
    .await
    .unwrap_err();
    assert_eq!(refused.kind(), "request branch", "{refused}");

    let moved = push_main_outside_cairn(&fx, "outside.rs");
    let base_moved = land_request_commit(
        &fx.orch,
        PROJECT,
        attempt,
        &branch,
        "Bump version",
        RequestCheckout::WholeCheckoutClean,
    )
    .await
    .unwrap_err();
    assert!(
        matches!(base_moved, RequestLandingError::BaseMoved(_)),
        "{base_moved:?}"
    );
    assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), moved);
    assert_eq!(
        cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
            .unwrap()
            .as_deref(),
        Some(moved.as_str())
    );

    let foreign = cairn_core_base::jj::discard_unlanded_bookmark_expecting(
        &fx.store,
        &fx.ctx.source_branch,
        &bookmark(&fx.ctx.source_branch).unwrap(),
    )
    .unwrap_err();
    assert!(foreign.contains("only a `request/` branch"), "{foreign}");
    discard_request_branch(&fx.orch, PROJECT, &branch, &first.commit)
        .await
        .expect("the unlanded request branch is discarded");
    assert_eq!(bookmark(&branch), None);
    assert_eq!(
        cairn_core_base::jj::read_local_branch_state(&fx.store, &branch)
            .unwrap()
            .git_ref,
        None
    );

    let second = seal(
        &fx,
        "req-2",
        &branch,
        &sealed_message(attempt),
        &[("VERSION", "1.2.3\n")],
    )
    .await
    .expect("a request seals again on the moved tip");
    assert_eq!(parents_of(&fx, &second.commit), vec![moved.clone()]);
    let landed = land_request_commit(
        &fx.orch,
        PROJECT,
        attempt,
        &branch,
        "Bump version",
        RequestCheckout::WholeCheckoutClean,
    )
    .await
    .expect("the request commit lands on the tip it was sealed on");
    assert_eq!(
        landed.landed_commit, second.commit,
        "nothing was carried or squashed"
    );
    assert_eq!(
        git_stdout(&fx.origin_path, &["rev-parse", "main"]),
        second.commit
    );
    assert_eq!(
        cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
            .unwrap()
            .as_deref(),
        Some(second.commit.as_str())
    );
    assert!(
        cairn_core::internal::orchestrator::base_advance::follow_probe::ran(&repo_path, "main"),
        "the default branch's follow-ups ran for the request landing"
    );

    let rows = count(
        &fx,
        "SELECT COUNT(*) FROM merge_attempt_events WHERE job_id = ?1",
        attempt,
    )
    .await;
    assert!(
        rows >= 5,
        "two attempts journaled their gates, outcomes and publication"
    );
    let unmarked = count(
        &fx,
        &format!(
            "SELECT COUNT(*) FROM merge_attempt_events WHERE job_id = ?1 AND \
             (merge_request_id IS NOT NULL OR detail IS NULL OR detail NOT LIKE \
             '%\"subject\":{{\"operatorRequest\":{{\"attemptId\":\"{attempt}\"%')"
        ),
        attempt,
    )
    .await;
    assert_eq!(
        unmarked, 0,
        "every request row carries subject.operatorRequest"
    );
    let intents = count(
        &fx,
        "SELECT COUNT(*) FROM merge_attempt_events WHERE job_id = ?1 AND state = 'executing' \
         AND detail LIKE '{\"publication\":%'",
        attempt,
    )
    .await;
    assert_eq!(intents, 1);
    assert_eq!(
        (
            count(&fx, "SELECT COUNT(*) FROM merge_requests WHERE ?1 = ?1", "").await,
            count(&fx, "SELECT COUNT(*) FROM jobs WHERE ?1 = ?1", "").await,
        ),
        rows_before,
        "a request landing writes no merge request and no job"
    );
    assert!(!cairn_core_base::merge_requests::context::resolution_probe::asked_about(attempt));

    retire_request_branch(&fx.orch, PROJECT, &branch, "main", &landed.landed_commit)
        .await
        .expect("the landed request branch retires");
    assert_eq!(bookmark(&branch), None);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_unknown_request_publication_settles_through_the_request_arm() {
    let Some(bin) = jj_bin() else { return };
    let fx = real_git_fixture(&bin).await;
    let attempt = "att-spike-c-recover";
    let branch = cairn_core_base::jj::request_branch(attempt);
    let tip = cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
        .unwrap()
        .unwrap();
    let sealed = seal(
        &fx,
        "req-recover",
        &branch,
        &sealed_message(attempt),
        &[("VERSION", "9\n")],
    )
    .await
    .unwrap();
    fx.jj
        .run(
            &fx.store,
            &[
                "bookmark",
                "set",
                "main",
                "-r",
                &sealed.commit,
                "--ignore-working-copy",
            ],
            "install the landing",
        )
        .unwrap();
    let tree =
        cairn_core_base::jj::sealed_tree_hash_via_git(&fx.jj, &fx.store, &sealed.commit).unwrap();
    let publication_id = format!("{attempt}-gate-publication-1");
    let journal = MergeAttemptJournal {
        attempt_id: &publication_id,
        project_id: PROJECT,
        merge_request_id: None,
        job_id: attempt,
        target_ref: "main",
        source_ref: &branch,
        policy_json: "{}",
    };
    let publication = Publication {
        target_branch: "main".into(),
        expected_old: tip.clone(),
        target_before: tip.clone(),
        landing_commit: sealed.commit.clone(),
        landing_tree: tree,
        source_branch: branch.clone(),
        source_before: sealed.commit.clone(),
        source_after: sealed.commit.clone(),
        shape: crate::actions::landing_record::PublicationShape::FastForward,
        merge_parent: None,
    };
    let db = fx.orch.db.local.clone();
    drop(
        begin_landing_publication(&db, &journal, publication.clone(), true, None)
            .await
            .unwrap(),
    );
    journal_publication_outcome(
        &db,
        &journal,
        &publication,
        &PublicationOutcome::Unknown("the process ended".into()),
    )
    .await
    .unwrap();

    let recovered = crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    assert!(
        recovered.contains(&crate::actions::landing_record::LandingRecovery::Recorded(
            sealed.commit.clone()
        )),
        "{recovered:?}"
    );
    let settled = db
        .query_opt_text(
            "SELECT detail FROM merge_attempt_events WHERE attempt_id = ?1 AND sequence = 3 \
             AND state = 'succeeded' AND merge_request_id IS NULL",
            params![publication_id.as_str()],
        )
        .await
        .unwrap()
        .expect("recovery journaled the landing");
    assert!(
        settled.contains(&sealed.commit) && settled.contains("operatorRequest"),
        "{settled}"
    );
    assert!(!cairn_core_base::merge_requests::context::resolution_probe::asked_about(attempt));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[serial_test::serial(jj)]
async fn an_ownerless_request_row_never_reaches_a_job_lookup_and_is_kept() {
    let Some(bin) = jj_bin() else { return };
    let fx = real_git_fixture(&bin).await;
    let attempt = "att-spike-c-orphan";
    let db = fx.orch.db.local.clone();
    let journal = MergeAttemptJournal {
        attempt_id: "att-spike-c-orphan-gate",
        project_id: PROJECT,
        merge_request_id: None,
        job_id: attempt,
        target_ref: "main",
        source_ref: "request/att-spike-c-orphan",
        policy_json: "{}",
    };
    crate::actions::merge::journal_merge_attempt_event(
        &db,
        &journal,
        0,
        "executing",
        &crate::actions::merge::JournalEntry::default(),
    )
    .await
    .unwrap();
    assert_eq!(
        count(&fx, "SELECT COUNT(*) FROM jobs WHERE id = ?1", attempt).await,
        0
    );

    let unsettled = crate::actions::human_approval::unsettled_attempts(&db)
        .await
        .unwrap();
    assert!(
        unsettled.iter().all(|row| row.job_id != attempt),
        "excluded by its subject"
    );
    crate::actions::default_landing::reconcile_approved_merges(&fx.orch).await;
    let recovered = crate::actions::landing_record::reconcile_pending_landings(&fx.orch).await;
    assert!(recovered.is_empty(), "{recovered:?}");
    assert!(
        !cairn_core_base::merge_requests::context::resolution_probe::asked_about(attempt),
        "no recovery pass resolved the attempt id as a job's merge request"
    );

    let rule = cairn_db::storage::retention::retention_for("merge_attempt_events").unwrap();
    assert_eq!(rule.rule.kind(), "owned");
    let mut state = cairn_db::storage::retention::EvictorState::default();
    cairn_db::storage::retention::run_pass(
        &db,
        chrono::Utc::now().timestamp() + 10 * 365 * 86_400,
        cairn_db::storage::retention::EvictorBudget::PRODUCTION,
        &mut state,
    )
    .await;
    assert_eq!(
        count(
            &fx,
            "SELECT COUNT(*) FROM merge_attempt_events WHERE job_id = ?1",
            attempt
        )
        .await,
        1,
        "the row outlives every eviction rule"
    );
}

mod declared_lands {
    use super::*;
    use cairn_common::executor_protocol::{CellOutcome, CheckoutSettlement};
    use cairn_common::requests::{
        ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct, FencedCommandReport,
        RequestAttemptOutcome,
    };
    use cairn_core::internal::fleet::CoreFleetExt2 as _;
    use cairn_core::operator_requests::fenced_command::consumer::{
        lands_report, perform_lands, CommandRun, LandsEnd, LandsRunner, Observed,
    };
    use cairn_core::operator_requests::fenced_command::declared;
    use cairn_core::operator_requests::wait::{render_fenced_command, FencedCommandOutput};
    use std::sync::atomic::{AtomicU32, Ordering};

    const CONFIG: &str = r#"approvedCommands:
  bump:
    label: Bump the version
    consequence: Sets {version} in package.json and lands that one commit.
    params:
      version:
        type: releaseVersion
        current: {path: package.json, jsonKey: version}
    command: ./bump {version}
    lands:
      paths: [package.json]
      message: "Bump version to {version}"
"#;

    fn package(version: &str) -> String {
        format!("{{\"version\":\"{version}\"}}\n")
    }

    async fn fixture(bin: &str) -> MergeFixture {
        let fx = setup_clean_merge_seeded(
            bin,
            cairn_core_base::services::RealGitClient,
            &[
                (".cairn/config.yaml", CONFIG),
                ("package.json", &package("1.2.3")),
            ],
        )
        .await;
        cairn_core::projects::library_trust::trust_for_test(&fx.orch.db.local, "proj-1").await;
        fx
    }

    fn frozen(fx: &MergeFixture, asked: &str) -> FencedCommandAct {
        let tip = cairn_core_base::jj::default_base_commit(&fx.jj, &fx.store, "main")
            .unwrap()
            .unwrap();
        let (settings, _) =
            cairn_core::config::project_settings::parse_project_settings(CONFIG).unwrap();
        let spec = settings.approved_commands.unwrap().remove("bump").unwrap();
        let resolved = declared::resolve(
            "bump",
            &spec,
            &[("version".to_string(), asked.to_string())].into(),
            &tip,
            &|path, key| {
                let text =
                    cairn_core_base::jj::text_at_revision(&fx.jj, &fx.store, &tip, path)?.unwrap();
                let value: serde_json::Value = serde_json::from_str(&text).unwrap();
                Ok(value[key].as_str().unwrap().to_string())
            },
        )
        .unwrap();
        FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: PROJECT.into(),
            branch: "main".into(),
            commit: tip,
            cwd: String::new(),
            command: resolved.command,
            timeout_ms: 1_000,
            node: "cairn://p/proj/1/1/builder".into(),
            sandbox: None,
            declaration: Some(resolved.declaration),
        }
    }

    #[derive(Clone, Copy, PartialEq)]
    enum Command {
        RacesMain,
        Clean,
        ExitsOne,
        WritesAnother,
    }

    struct FakeRun<'a> {
        fx: &'a MergeFixture,
        command: Command,
        writes: &'static str,
        runs: AtomicU32,
    }

    impl<'a> FakeRun<'a> {
        fn new(fx: &'a MergeFixture, command: Command, writes: &'static str) -> Self {
            Self {
                fx,
                command,
                writes,
                runs: AtomicU32::new(0),
            }
        }

        fn runs(&self) -> u32 {
            self.runs.load(Ordering::SeqCst)
        }
    }

    #[async_trait::async_trait]
    impl LandsRunner for FakeRun<'_> {
        async fn run(&self, _: &Orchestrator, base: &str) -> CommandRun {
            let run = self.runs.fetch_add(1, Ordering::SeqCst) + 1;
            let written = if self.command == Command::WritesAnother {
                "9.9.9"
            } else {
                self.writes
            };
            let (request, delta) = request_delta(
                self.fx,
                &format!("req-declared-{run}"),
                base,
                &[("package.json", &package(written))],
            );
            if self.command == Command::RacesMain && run == 1 {
                push_main_outside_cairn(self.fx, "outside.rs");
            }
            CommandRun {
                observed: Observed::Ran {
                    exit_code: Some(if self.command == Command::ExitsOne {
                        1
                    } else {
                        0
                    }),
                    timed_out: false,
                    output: String::new(),
                    duration_ms: None,
                    environment: None,
                    profile_refusal: None,
                    sandbox_denials: Vec::new(),
                    stopped: None,
                    teardown: None,
                    started_at_ms: None,
                    checkout: None,
                    device_id: String::new(),
                    connection_generation: 4,
                },
                request,
                delta: Some(delta),
            }
        }

        async fn recheck(&self, _: &Orchestrator) -> Result<(), String> {
            Ok(())
        }
    }

    struct CellRun<'a> {
        fx: &'a MergeFixture,
        name: &'static str,
        exit_code: i32,
        delta: bool,
        races: bool,
        settlement: Option<CheckoutSettlement>,
        only_first_unclean: bool,
        runs: AtomicU32,
    }

    #[async_trait::async_trait]
    impl LandsRunner for CellRun<'_> {
        async fn run(&self, orch: &Orchestrator, base: &str) -> CommandRun {
            let run = self.runs.fetch_add(1, Ordering::SeqCst) + 1;
            let (request, delta) = request_delta(
                self.fx,
                &format!("req-{}-{run}", self.name),
                base,
                &[("package.json", &package("1.2.4"))],
            );
            if self.races && run == 1 {
                push_main_outside_cairn(self.fx, "outside.rs");
            }
            let mut metadata = orch.fleet.execution_meta_for_test();
            metadata.executor_device_id = "device-1".into();
            metadata.executor_connection_generation = 4;
            metadata.checkout_settlement = self
                .settlement
                .clone()
                .filter(|_| run == 1 || !self.only_first_unclean);
            let outcome = CellOutcome::Completed {
                request_id: request.request_id.clone(),
                attempt_id: request.attempt_id.clone(),
                exit_code: Some(self.exit_code),
                output: "bumped\n".into(),
                timed_out: false,
                metadata,
                mutation_delta: self.delta.then(|| Box::new(delta)),
                sandbox_denials: Vec::new(),
                tracked_modifications: None,
                node_scratch: None,
            };
            CommandRun::from_cell(request, &outcome)
        }

        async fn recheck(&self, _: &Orchestrator) -> Result<(), String> {
            Ok(())
        }
    }

    async fn land_cell(
        fx: &MergeFixture,
        run: &CellRun<'_>,
    ) -> (RequestAttemptOutcome, FencedCommandReport, String) {
        let accepted = FencedCommandAcceptance {
            act: frozen(fx, "sm"),
            witness: ExecutorFloorWitness {
                connection_generation: 4,
                executor_build_id: "build-9".into(),
                boot_generation: "boot-1".into(),
                floor_fingerprint: "f".repeat(64),
                floor_measured_at_unix_ms: 1,
            },
            scratch_head: None,
        };
        let attempt = format!("att-{}", run.name);
        let landed = perform_lands(&fx.orch, &attempt, &accepted.act, run).await;
        let report = lands_report(&landed, &accepted, "mac", &attempt).unwrap();
        let body: FencedCommandReport = serde_json::from_value(report.document).unwrap();
        let filer = render_fenced_command(
            "cairn://requests/1",
            &body,
            &report.outcome,
            FencedCommandOutput::Window,
        );
        (report.outcome, body, filer)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_run_with_nothing_to_land_says_whether_its_changes_were_lost_or_never_made() {
        const UNCHANGED: &str = "the command changed no tracked file, so there is nothing to land";
        const UNSAVED: &str = "the command exited 0, but Cairn could not save its changes to a commit, so nothing landed. Anything it did outside the checkout stands; check that before asking to run it again";
        const UNCLEANED: &str = "the command exited 0, but it returned no changes and its checkout cleanup failed, so whether it changed a tracked file is unknown; nothing landed. Anything it did outside the checkout stands; check that before asking to run it again";
        const UPLOAD: &str = "failed to upload sealed mutation delta after execution: the runner could not be reached. Commit abc123 keeps a copy on this machine only, at `refs/cairn/rescue/1`.";
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin).await;
        let main = git_stdout(&fx.origin_path, &["rev-parse", "main"]);
        let settlement = |publication: Option<&str>, cleanup: Option<&str>, nested: &[&str]| {
            Some(CheckoutSettlement {
                publication_failure: publication.map(Into::into),
                cleanup_failure: cleanup.map(Into::into),
                excluded_nested_repositories: nested.iter().map(|path| path.to_string()).collect(),
            })
        };
        for (name, exit_code, settlement, detail, said) in [
            ("unchanged", 0, None, UNCHANGED, vec![]),
            (
                "unsealed",
                0,
                settlement(Some("seal cell delta: index is locked"), None, &[]),
                UNSAVED,
                vec!["seal cell delta: index is locked"],
            ),
            (
                "unuploaded",
                0,
                settlement(Some(UPLOAD), None, &["vendor/tool"]),
                UNSAVED,
                vec![UPLOAD, "their files were not committed: vendor/tool"],
            ),
            (
                "uncleaned",
                0,
                settlement(None, Some("device busy"), &[]),
                UNCLEANED,
                vec!["Checkout cleanup failed: device busy"],
            ),
            (
                "uncleaned-after-the-check",
                0,
                settlement(None, Some("persist released cell authority: disk full"), &[]),
                UNCLEANED,
                vec!["Checkout cleanup failed: persist released cell authority: disk full"],
            ),
            (
                "nested",
                0,
                settlement(None, None, &["vendor/tool"]),
                "no tracked file changed outside the nested Git repositories left out of the commit, so there is nothing to land",
                vec!["their files were not committed: vendor/tool"],
            ),
            (
                "exited",
                3,
                settlement(Some(UPLOAD), Some("device busy"), &[]),
                "the command exited 3; nothing lands",
                vec![UPLOAD, "Checkout cleanup failed: device busy"],
            ),
        ] {
            let run = CellRun {
                fx: &fx,
                name,
                exit_code,
                delta: false,
                races: false,
                settlement,
                only_first_unclean: false,
                runs: AtomicU32::new(0),
            };
            let (outcome, body, filer) = land_cell(&fx, &run).await;
            assert_eq!(run.runs.load(Ordering::SeqCst), 1, "{name}");
            assert_eq!(outcome, RequestAttemptOutcome::Failed, "{name}");
            assert!(body.ran, "{name}");
            assert_eq!(body.exit_code, Some(exit_code), "{name}");
            assert_eq!(body.output, "bumped\n", "{name}");
            assert_eq!(body.landed_commit, None, "{name}");
            assert_eq!(body.detail.as_deref(), Some(detail), "{name}");
            assert_eq!(body.checkout_notes.len(), said.len(), "{name}");
            for said in said {
                assert!(filer.contains(said), "{name}: {filer}");
            }
            assert_eq!(filer.contains(UNCHANGED), name == "unchanged", "{filer}");
            assert_eq!(git_stdout(&fx.origin_path, &["rev-parse", "main"]), main);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_failed_cleanup_after_a_landing_leaves_it_landed_and_names_each_run() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin).await;
        let run = CellRun {
            fx: &fx,
            name: "landed",
            exit_code: 0,
            delta: true,
            races: true,
            settlement: Some(CheckoutSettlement {
                cleanup_failure: Some("device busy".into()),
                excluded_nested_repositories: vec!["vendor/tool".into()],
                ..Default::default()
            }),
            only_first_unclean: false,
            runs: AtomicU32::new(0),
        };
        let (outcome, body, filer) = land_cell(&fx, &run).await;
        assert_eq!(outcome, RequestAttemptOutcome::Done, "{filer}");
        assert_eq!(
            body.landed_commit,
            Some(git_stdout(&fx.origin_path, &["rev-parse", "main"]))
        );
        assert_eq!(
            run.runs.load(Ordering::SeqCst),
            2,
            "only main moving reruns it"
        );
        for said in [
            "\nRun 1: Checkout cleanup failed: device busy\n",
            "\nCheckout cleanup failed: device busy\n",
            "their files were not committed: vendor/tool",
        ] {
            assert!(filer.contains(said), "{filer}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_clean_landing_attributes_an_earlier_runs_failed_cleanup_to_that_run() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin).await;
        let run = CellRun {
            fx: &fx,
            name: "landed-clean",
            exit_code: 0,
            delta: true,
            races: true,
            settlement: Some(CheckoutSettlement {
                cleanup_failure: Some("device busy".into()),
                ..Default::default()
            }),
            only_first_unclean: true,
            runs: AtomicU32::new(0),
        };
        let (outcome, body, filer) = land_cell(&fx, &run).await;
        assert_eq!(outcome, RequestAttemptOutcome::Done, "{filer}");
        assert_eq!(run.runs.load(Ordering::SeqCst), 2);
        let notes: Vec<_> = body
            .checkout_notes
            .iter()
            .map(|note| (note.earlier_run, note.text.as_str()))
            .collect();
        assert_eq!(
            notes,
            [(true, "Run 1: Checkout cleanup failed: device busy")]
        );
    }

    fn set_main(jj: &cairn_core_base::jj::JjEnv, store: &Path, commit: &str) {
        cairn_core_base::jj::record_default_origin_observation(jj, store, "main", commit).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn main_moving_inside_the_seal_reruns_the_command_on_the_new_tip() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin).await;
        let bookmark = |name: &str| cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, name);
        let sm = frozen(&fx, "sm");
        let before = bookmark("main").unwrap();
        let moved = push_main_outside_cairn(&fx, "moved-in-seal.rs");
        fx.jj
            .run(
                &fx.store,
                &["git", "fetch", "--ignore-working-copy"],
                "fetch main",
            )
            .unwrap();
        set_main(&fx.jj, &fx.store, &before);
        let (jj, store, target) = (fx.jj.clone(), fx.store.clone(), moved.clone());
        *cairn_core::runs::publication::AFTER_EXACT_CAPTURE
            .lock()
            .unwrap() = Some(Box::new(move || set_main(&jj, &store, &target)));

        let run = FakeRun::new(&fx, Command::Clean, "1.2.4");
        let landed = perform_lands(&fx.orch, "att-bump-seal", &sm, &run).await;
        let LandsEnd::Landed { commit, base, .. } = &landed.end else {
            panic!("{landed:?}");
        };
        assert_eq!(run.runs(), 2, "the seal saw main move, so it ran again");
        assert_eq!(base.as_deref(), Some(moved.as_str()));
        assert_eq!(parents_of(&fx, commit), vec![moved.clone()]);
        assert_eq!(
            bookmark(&cairn_core_base::jj::request_branch("att-bump-seal")),
            None
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_declared_bump_lands_once_reruns_when_main_moves_and_is_adopted_after() {
        let Some(bin) = jj_bin() else { return };
        let fx = fixture(&bin).await;
        let bookmark = |name: &str| cairn_core_base::jj::bookmark_commit(&fx.jj, &fx.store, name);
        let rows_before = (
            count(&fx, "SELECT COUNT(*) FROM merge_requests WHERE ?1 = ?1", "").await,
            count(&fx, "SELECT COUNT(*) FROM jobs WHERE ?1 = ?1", "").await,
        );
        let sm = frozen(&fx, "sm");
        let md = frozen(&fx, "md");

        let racing = FakeRun::new(&fx, Command::RacesMain, "1.2.4");
        let landed = perform_lands(&fx.orch, "att-bump-1", &sm, &racing).await;
        let LandsEnd::Landed {
            commit,
            sealed,
            base,
        } = &landed.end
        else {
            panic!("{landed:?}");
        };
        assert_eq!(
            racing.runs(),
            2,
            "main moved once, so the command ran twice"
        );
        assert_eq!(landed.runs, 2);
        assert_eq!(sealed.as_deref(), Some(commit.as_str()));
        assert_eq!(parents_of(&fx, commit), vec![base.clone().unwrap()]);
        assert_eq!(&git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
        assert_eq!(
            git_stdout(&fx.origin_path, &["show", "main:package.json"]),
            package("1.2.4").trim()
        );
        let message = git_stdout(&fx.origin_path, &["log", "-1", "--format=%B", "main"]);
        assert!(message.starts_with("Bump version to 1.2.4"), "{message}");
        assert!(
            message.contains(&format!(
                "Cairn-Request-Act: {}",
                declared::act_sha(&sm).unwrap()
            )) && message.contains(&cairn_core_base::jj::request_attempt_trailer("att-bump-1")),
            "{message}"
        );
        assert_eq!(
            bookmark(&cairn_core_base::jj::request_branch("att-bump-1")),
            None
        );
        declared::verify_landed(&fx.orch, &sm, commit)
            .await
            .unwrap();
        assert!(
            declared::verify_landed(&fx.orch, &sm, base.as_ref().unwrap())
                .await
                .is_err()
        );

        let again = FakeRun::new(&fx, Command::Clean, "1.2.4");
        let adopted = perform_lands(&fx.orch, "att-bump-2", &sm, &again).await;
        assert_eq!(
            adopted.end,
            LandsEnd::Landed {
                commit: commit.clone(),
                sealed: None,
                base: None
            }
        );
        assert_eq!(again.runs(), 0);

        let stale_run = FakeRun::new(&fx, Command::Clean, "1.3.0");
        let stale = perform_lands(&fx.orch, "att-bump-3", &md, &stale_run).await;
        assert!(
            matches!(&stale.end, LandsEnd::Failed(why) if why.contains("stale against main's 1.2.4")),
            "{stale:?}"
        );
        assert_eq!(stale_run.runs(), 0);

        let next = frozen(&fx, "sm");
        for (attempt, command, refusal) in [
            ("att-bump-4", Command::ExitsOne, "exited 1"),
            (
                "att-bump-5",
                Command::WritesAnother,
                "not the 1.2.5 the card shows",
            ),
        ] {
            let run = FakeRun::new(&fx, command, "1.2.5");
            let refused = perform_lands(&fx.orch, attempt, &next, &run).await;
            assert!(
                matches!(&refused.end, LandsEnd::Failed(why) if why.contains(refusal)),
                "{refused:?}"
            );
            assert_eq!(run.runs(), 1);
            assert_eq!(
                bookmark(&cairn_core_base::jj::request_branch(attempt)),
                None
            );
            assert_eq!(&git_stdout(&fx.origin_path, &["rev-parse", "main"]), commit);
        }

        assert_eq!(
            (
                count(&fx, "SELECT COUNT(*) FROM merge_requests WHERE ?1 = ?1", "").await,
                count(&fx, "SELECT COUNT(*) FROM jobs WHERE ?1 = ?1", "").await,
            ),
            rows_before,
            "a declared landing writes no merge request and no job"
        );
    }
}
