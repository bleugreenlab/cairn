use cairn_core::config::project_settings::CheckCommand;
use cairn_core::execution::checks::handoff::{
    arm_on_pr_artifact, carried_head_suites, file_carried_head_lanes, handoff_suites,
    owed_write_lanes, plan_suite, requester_label, short, Armed, Refile, SuitePlan, CARRIED,
    HANDOFF,
};
use cairn_core::execution::checks::requests;
use cairn_core::execution::checks::requests::testing::{commit, passed_batch};
use cairn_core::execution::checks::requests::{
    load_request, subscribe_settlements, CheckRequestAnswer, CheckRequestRow, FiledRequest,
};
use cairn_core::execution::gates::vocabulary::{
    CheckVerdictFact, GateContext, GateFact as _, GateOutcome,
};
use cairn_core::internal::fleet::{
    CoreFleetExt as _, DispatchFleetExt as _, ListenerFleetExt as _,
};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core_base::storage::{LocalDb, RowExt as _};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

const AGENT_BRANCH: &str = "agent/proj-7-builder-0";
const HOME: &str = "cairn://p/proj/7/1/builder";

fn checks(yaml: &str) -> HashMap<String, CheckCommand> {
    serde_yaml::from_str(yaml).unwrap()
}

const CADENCES: &str = "
w: {command: w, when: write}
r: {command: r, when: review}
h: {command: h, when: handoff}
m: {command: m, when: main, mainCadence: {platforms: [linux], notify: testing}}
";

#[test]
fn a_handoff_files_only_handoff_suites_and_a_carried_head_only_write_suites() {
    let checks = checks(CADENCES);
    assert_eq!(handoff_suites(&checks, None), vec!["h"]);
    assert_eq!(
        carried_head_suites(&checks, None),
        vec!["w"],
        "a base-advance replay never re-arms a handoff suite"
    );
    let none_apply = HashSet::new();
    assert!(handoff_suites(&checks, Some(&none_apply)).is_empty());
    assert!(carried_head_suites(&checks, Some(&none_apply)).is_empty());
}

fn open_row(id: &str, suite: &str, commit: Option<&str>, state: &str) -> CheckRequestRow {
    CheckRequestRow {
        id: id.into(),
        project_id: "p".into(),
        suite: suite.into(),
        revision_spec: commit.map(str::to_string),
        subject_job_id: Some("j".into()),
        selector_json: None,
        retry: false,
        consumer: "requested".into(),
        requester_ref: requester_label(HANDOFF, HOME),
        requester_job_id: Some("j".into()),
        state: state.into(),
        commit_sha: commit.map(str::to_string),
        filing_sha: None,
        queued_replacement_reason: None,
        seat: None,
        seat_reason: None,
        request_id: None,
        executor: None,
        diagnostic: None,
        held_by: None,
        held_at_ms: None,
        held_count: 0,
        pinned_executor: None,
        waiting_to_learn: None,
        observation_id: None,
        outcome_json: None,
        evidence: None,
        cancel_requested_by: None,
        accepted_at_ms: 1,
        queued_at_ms: None,
        state_since_ms: 1,
        updated_ms: 1,
        publication_id: None,
        cadence: Some(HANDOFF.into()),
        number: 1,
        selection: cairn_fleet::check_declaration::RequestedSelection::Related,
    }
}

fn ids<'a>(rows: &[&'a CheckRequestRow]) -> Vec<&'a str> {
    rows.iter().map(|row| row.id.as_str()).collect()
}

#[test]
fn a_handoff_on_a_head_whose_lane_is_open_or_recorded_files_nothing() {
    let changed = |_: &str| true;
    for state in ["running", "recorded"] {
        let rows = vec![
            open_row("at-head", "rust-tests", Some("new"), state),
            open_row("older", "rust-tests", Some("old"), "running"),
        ];
        assert_eq!(
            plan_suite(&rows, "rust-tests", "new", Refile::Open, changed),
            SuitePlan::AlreadyAtHead,
            "{state}"
        );
    }
    let rows = vec![open_row("died", "rust-tests", Some("new"), "failed")];
    assert_eq!(
        plan_suite(&rows, "rust-tests", "new", Refile::Open, changed),
        SuitePlan::File { supersede: vec![] }
    );
}

#[test]
fn a_lane_owed_at_the_head_refiles_over_a_recorded_lane_but_not_an_open_one() {
    let changed = |_: &str| true;
    let recorded = vec![open_row("earlier-build", "w", Some("new"), "recorded")];
    assert_eq!(
        plan_suite(&recorded, "w", "new", Refile::Recorded, changed),
        SuitePlan::File { supersede: vec![] }
    );
    let open = vec![open_row("queued", "w", Some("new"), "queued")];
    assert_eq!(
        plan_suite(&open, "w", "new", Refile::Recorded, changed),
        SuitePlan::AlreadyAtHead
    );
}

#[test]
fn a_handoff_owes_only_the_write_lanes_its_head_reads_as_absent() {
    use cairn_core::execution::checks_status::{test_status, NodeCheckState, WaveCadence};
    let statuses = [
        test_status("w-absent", "advisory", "write", NodeCheckState::Pending),
        test_status("w-passed", "advisory", "write", NodeCheckState::Passed),
        test_status(
            "w-excluded",
            "advisory",
            "write",
            NodeCheckState::NotApplicable,
        ),
        test_status("r-absent", "advisory", "review", NodeCheckState::Pending),
    ];
    assert_eq!(
        owed_write_lanes(&statuses, WaveCadence::default()),
        vec!["w-absent"]
    );
    assert!(
        owed_write_lanes(&statuses, WaveCadence::writing_for_test()).is_empty(),
        "a write wave in flight will answer it"
    );
}

#[test]
fn a_newer_head_supersedes_an_older_lane_only_when_its_inputs_changed() {
    let rows = vec![
        open_row("changed", "rust-tests", Some("old-a"), "running"),
        open_row("unresolved", "rust-tests", None, "queued"),
        open_row("settled", "rust-tests", Some("old-a"), "recorded"),
        open_row("sibling", "rust-lint", Some("old-a"), "running"),
    ];
    let SuitePlan::File { supersede } =
        plan_suite(&rows, "rust-tests", "new", Refile::Open, |_| true)
    else {
        panic!("changed inputs file a new lane");
    };
    assert_eq!(ids(&supersede), vec!["changed", "unresolved"]);

    let rows = vec![
        open_row("same-inputs", "rust-tests", Some("old-b"), "running"),
        open_row("changed", "rust-tests", Some("old-a"), "queued"),
    ];
    match plan_suite(&rows, "rust-tests", "new", Refile::Open, |commit| {
        commit == "old-a"
    }) {
        SuitePlan::Keep { running, supersede } => {
            assert_eq!(running.id, "same-inputs");
            assert_eq!(ids(&supersede), vec!["changed"]);
        }
        other => panic!("an unchanged running lane is kept: {other:?}"),
    }
}

const CONTRACT: &str = "checks:
  a-lane:
    command: echo a
    executor: {requiredToolchains: [bun]}
    when: write
    impact: [a/**]
  b-lane:
    command: echo b
    executor: {requiredToolchains: [bun]}
    when: write
    impact: [b/**]
  heavy:
    command: echo heavy
    when: handoff
    impact: [a/**, b/**]
";

fn recipe_snapshot() -> String {
    serde_json::json!({
        "recipe": {
            "id": "r", "name": "Recipe", "description": null, "trigger": "manual",
            "nodes": [
                {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
            ],
            "edges": [
                {"id": "edge-1", "edgeType": "context", "sourceNodeId": "builder", "sourceHandle": "context-out", "targetNodeId": "pr", "targetHandle": "context-in"}
            ]
        },
        "agents": {}, "skills": {},
        "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
        "createdAt": 1
    })
    .to_string()
}

struct Fixture {
    _home: tempfile::TempDir,
    _project: tempfile::TempDir,
    orch: Orchestrator,
    local: Arc<LocalDb>,
    repo: std::path::PathBuf,
    main: String,
    agent: String,
}

impl Fixture {
    fn import(&self) {
        let jj = cairn_core_base::jj::environment(&self.orch.jj_binary_path, &self.orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&self.orch.config_dir, &self.repo);
        cairn_core_base::jj::ensure_project_store(&jj, &store, &self.repo).unwrap();
    }

    async fn rows_of(&self, job: &str) -> Vec<CheckRequestRow> {
        let mut rows = Vec::new();
        for cadence in [HANDOFF, CARRIED] {
            rows.extend(
                requests::requests_of_cadence(&self.local, job, cadence, 50)
                    .await
                    .unwrap(),
            );
        }
        rows
    }
}

async fn fixture(bin: &str) -> Fixture {
    fixture_with(bin, CONTRACT).await
}

async fn fixture_with(bin: &str, contract: &str) -> Fixture {
    use cairn_core_base::jj::testing::{git, init_project};
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path().to_path_buf();
    init_project(&repo);
    let main = commit(
        &repo,
        &[(".cairn/config.yaml", contract), ("a/x", "1"), ("b/y", "1")],
        "contract",
    );
    git(&repo, &["checkout", "-q", "-b", AGENT_BRANCH]);
    let agent = commit(&repo, &[("a/x", "2"), ("b/y", "2")], "agent work");
    git(&repo, &["checkout", "-q", "main"]);

    let config_dir = home.path().to_path_buf();
    let local = Arc::new(
        LocalDb::open_migrated_for_test(config_dir.join("checks.db"))
            .await
            .unwrap(),
    );
    local
        .execute_script(format!(
            "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('ws','w',1,1);
             INSERT INTO projects(id,workspace_id,name,key,repo_path,default_branch,created_at,updated_at)
               VALUES('p','ws','P','proj','{repo}','main',1,1);
             INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
               VALUES('i','p',7,'I','active','active','none',1,1);
             INSERT INTO jobs(id,project_id,issue_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('x','p','i','running','helper','helper','{AGENT_BRANCH}','main',1,1);",
            repo = repo.to_string_lossy()
        ))
        .await
        .unwrap();
    cairn_core::projects::library_trust::trust_for_test(&local, "p").await;
    local
        .execute(
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,snapshot,started_at,seq)
               VALUES('e','r','i','p','running',?1,1,1)",
            (recipe_snapshot(),),
        )
        .await
        .unwrap();
    local
        .execute(
            "INSERT INTO jobs(id,project_id,issue_id,execution_id,recipe_node_id,status,node_name,uri_segment,branch,base_branch,created_at,updated_at)
               VALUES('j','p','i','e','builder','running','builder','builder',?1,'main',1,1)",
            (AGENT_BRANCH,),
        )
        .await
        .unwrap();
    let search = Arc::new(
        cairn_core_base::storage::SearchIndex::open_or_create(config_dir.join("search")).unwrap(),
    );
    let orch = Orchestrator::builder(
        Arc::new(cairn_core_base::db::DbState::new(local.clone(), search)),
        Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
        config_dir,
        cairn_core::surface_testing::surface_ports(),
    )
    .fixture_compute_budgets()
    .jj_binary_path(bin.to_string())
    .build();
    orch.fleet.enter_test_admission();
    let fixture = Fixture {
        _home: home,
        _project: project,
        orch,
        local,
        repo,
        main,
        agent,
    };
    fixture.import();
    fixture
}

#[tokio::test]
async fn a_pr_artifact_write_arms_one_handoff_wave_and_a_replay_arms_none() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let f = fixture(&bin).await;
    let orch = &f.orch;
    f.local
        .execute(
            "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,requester_job_id,
                priority,state,commit_sha,open_key,accepted_at_ms,state_since_ms,updated_ms,cadence)
             VALUES('older','p','heavy','j','requested',?1,'j','review_check','running',?2,'older-key',1,1,1,'handoff')",
            (requester_label(HANDOFF, HOME), f.main.clone()),
        )
        .await
        .unwrap();

    let (head, filed, superseded, owed) = match arm_on_pr_artifact(orch, "j").await.unwrap() {
        Armed::Wave {
            head,
            filed,
            superseded,
            owed,
            ..
        } => (head, filed, superseded, owed),
        other => panic!("a PR-shipping job's artifact write arms a wave: {other:?}"),
    };
    assert_eq!(head, f.agent, "at the job's logical head");
    assert_eq!(
        filed.iter().map(|r| r.suite.as_str()).collect::<Vec<_>>(),
        vec!["heavy"],
        "one lane per handoff suite, and no write or review suite"
    );
    assert_eq!(
        owed.iter().map(|r| r.suite.as_str()).collect::<Vec<_>>(),
        vec!["a-lane", "b-lane"],
        "the head's absent write lanes are owed at handoff"
    );
    for request in &owed {
        requests::forget_driver_for_test(&request.id);
        let row = load_request(&f.local, "p", &request.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.cadence.as_deref(), Some(CARRIED));
        assert_eq!(row.commit_sha.as_deref(), Some(f.agent.as_str()));
    }
    let lane = load_request(&f.local, "p", &filed[0].id)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(lane.commit_sha.as_deref(), Some(f.agent.as_str()));
    assert_eq!(lane.cadence.as_deref(), Some(HANDOFF));
    assert_eq!(lane.requester_ref, requester_label(HANDOFF, HOME));
    assert_eq!(lane.consumer, "requested", "filed as a requested check");
    assert_eq!(superseded, vec!["older".to_string()]);
    let older = load_request(&f.local, "p", "older").await.unwrap().unwrap();
    assert_eq!(older.state, "cancelled", "{older:?}");

    // WHY: Stop the driver to keep the first request open while the same-head patch is tested.
    requests::forget_driver_for_test(&lane.id);
    let open_before = f
        .rows_of("j")
        .await
        .iter()
        .filter(|row| row.is_open())
        .count();
    match arm_on_pr_artifact(orch, "j").await.unwrap() {
        Armed::Wave {
            filed,
            superseded,
            already,
            owed,
            ..
        } => {
            let lane = load_request(&f.local, "p", &lane.id)
                .await
                .unwrap()
                .unwrap();
            assert!(filed.is_empty(), "nothing filed: {filed:?} ({lane:?})");
            assert!(owed.is_empty(), "owed lanes still open: {owed:?}");
            assert!(superseded.is_empty(), "nothing cancelled: {superseded:?}");
            assert_eq!(already, vec!["heavy"]);
        }
        other => panic!("{other:?}"),
    }
    assert_eq!(
        f.rows_of("j")
            .await
            .iter()
            .filter(|row| row.is_open())
            .count(),
        open_before,
        "one open row per suite"
    );

    let before = f.rows_of("j").await.len();
    let Armed::Wave { filed, already, .. } = file_carried_head_lanes(orch, "j").await.unwrap()
    else {
        panic!("a replayed PR-shipping job owes its carried head's write lanes");
    };
    assert!(
        filed.is_empty(),
        "the handoff already filed them: {filed:?}"
    );
    assert_eq!(
        already,
        vec!["a-lane", "b-lane"],
        "a base-advance replay arms only write lanes, never a handoff suite"
    );
    let handoff_rows = f
        .rows_of("j")
        .await
        .into_iter()
        .filter(|row| row.cadence.as_deref() == Some(HANDOFF))
        .count();
    assert_eq!(
        handoff_rows, 2,
        "still only `older` and the one handoff lane"
    );
    assert_eq!(f.rows_of("j").await.len(), before);

    assert!(matches!(
        arm_on_pr_artifact(orch, "x").await.unwrap(),
        Armed::NotShipping
    ));
    assert!(matches!(
        file_carried_head_lanes(orch, "x").await.unwrap(),
        Armed::NotShipping
    ));
    let any_for_x = f
        .local
        .query_opt(
            "SELECT COUNT(*) FROM check_requests WHERE requester_job_id='x'",
            (),
            |row| row.i64(0),
        )
        .await
        .unwrap();
    assert_eq!(any_for_x, Some(0), "a non-PR-shipping job arms nothing");
}

async fn settle_all(local: &LocalDb, ids: &[String]) {
    tokio::time::timeout(std::time::Duration::from_secs(120), async {
        loop {
            let mut settled = subscribe_settlements();
            let mut open = false;
            for id in ids {
                open |= load_request(local, "p", id)
                    .await
                    .unwrap()
                    .unwrap()
                    .is_open();
            }
            if !open {
                return;
            }
            let _ = tokio::time::timeout(std::time::Duration::from_millis(500), settled.changed())
                .await;
        }
    })
    .await
    .expect("the lanes settle");
}

async fn disposition(local: &LocalDb, filed: &FiledRequest) -> String {
    let row = load_request(local, "p", &filed.id).await.unwrap().unwrap();
    match CheckRequestAnswer::of_settled(&row) {
        Some(CheckRequestAnswer::Complete { result }) => {
            assert!(result.passed && result.no_verdict.is_none(), "{row:?}");
            result.disposition.clone()
        }
        other => panic!("{} settled without a verdict: {other:?}", filed.suite),
    }
}

#[test]
#[serial_test::serial(jj)]
fn a_carried_head_runs_its_changed_write_lane_and_reuses_the_unchanged_one() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::jj::testing::git;
    use std::sync::atomic::{AtomicUsize, Ordering};
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("carried head lanes", move || async move {
        let f = fixture(&bin).await;
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = f
            .orch
            .fleet
            .attach_executor_with_toolchains(sender, &["bun"]);
        f.orch.fleet.announce_room_for_test(
            cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
            generation,
        );
        let fleet = f.orch.fleet.clone();
        let runs = Arc::new(AtomicUsize::new(0));
        let offers = Arc::new(AtomicUsize::new(0));
        let counted = runs.clone();
        let offered = offers.clone();
        let executor = cairn_common::task::spawn(async move {
            while let Some(message) = machine.recv().await {
                match message {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        offered.fetch_add(1, Ordering::SeqCst);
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
                        counted.fetch_add(1, Ordering::SeqCst);
                        let outcome = passed_batch(&request, &batch.items[0].header, generation);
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
        });

        let Armed::Wave { filed, .. } = file_carried_head_lanes(&f.orch, "j").await.unwrap() else {
            panic!("the first head's write lanes are filed");
        };
        let ids: Vec<String> = filed.iter().map(|r| r.id.clone()).collect();
        settle_all(&f.local, &ids).await;
        assert_eq!(
            runs.load(Ordering::SeqCst),
            2,
            "both lanes ran on the first head"
        );

        commit(&f.repo, &[("a/w", "main moved")], "main advance");
        git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
        git(&f.repo, &["rebase", "-q", "main"]);
        git(&f.repo, &["checkout", "-q", "main"]);
        f.import();

        let Armed::Wave { head, filed, .. } = file_carried_head_lanes(&f.orch, "j").await.unwrap()
        else {
            panic!("the carried head's write lanes are filed");
        };
        assert_ne!(head, f.agent, "the replay carried the branch to a new head");
        let ids: Vec<String> = filed.iter().map(|r| r.id.clone()).collect();
        settle_all(&f.local, &ids).await;
        let by_suite: HashMap<&str, &FiledRequest> =
            filed.iter().map(|r| (r.suite.as_str(), r)).collect();
        assert_eq!(disposition(&f.local, by_suite["a-lane"]).await, "fresh");
        assert_eq!(disposition(&f.local, by_suite["b-lane"]).await, "cached");
        assert_eq!(
            runs.load(Ordering::SeqCst),
            3,
            "only the lane whose inputs changed ran again"
        );
        assert_eq!(
            offers.load(Ordering::SeqCst),
            3,
            "one offer per lane that ran, none for the reused one"
        );
        executor.abort();
    });
}

const BASE_RELATIVE_CONTRACT: &str = "checks:
  fmt:
    command: echo fmt
    executor: {requiredToolchains: [bun]}
    when: write
    baseRelative: true
    impact: [a/**]
  heavy:
    command: echo heavy
    executor: {requiredToolchains: [bun]}
    when: handoff
    baseRelative: true
    impact: [a/**]
";

#[test]
#[serial_test::serial(jj)]
fn base_relative_lanes_answer_the_head_their_node_judged_when_stacked_or_landed() {
    use cairn_common::executor_protocol::ExecutorMessage;
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("base-relative handoff lanes", move || async move {
        for (stacked, own_files) in [(true, "a/z"), (false, "a/x\nb/y")] {
            let f = fixture_with(&bin, BASE_RELATIVE_CONTRACT).await;
            let (target, base, judged) = if stacked {
                git(&f.repo, &["branch", "agent/parent", &f.agent]);
                git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
                let child = commit(&f.repo, &[("a/z", "1")], "child work");
                git(&f.repo, &["checkout", "-q", "main"]);
                ("agent/parent", f.agent.clone(), child)
            } else {
                git(&f.repo, &["update-ref", "refs/heads/main", &f.agent]);
                ("main", f.main.clone(), f.agent.clone())
            };
            f.import();
            f.local
                .execute("UPDATE jobs SET base_branch=?1 WHERE id='j'", (target,))
                .await
                .unwrap();
            f.local
            .execute(
                "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
                   VALUES('carry-1','p','store',?1,'earlier',?2,?4,?3,'op','[]','[]','accepted',1)",
                (AGENT_BRANCH, judged.clone(), base, target),
            )
            .await
            .unwrap();

            let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
            let generation = f
                .orch
                .fleet
                .attach_executor_with_toolchains(sender, &["bun"]);
            f.orch.fleet.announce_room_for_test(
                cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID,
                generation,
            );
            let fleet = f.orch.fleet.clone();
            let shipped = Arc::new(std::sync::Mutex::new(Vec::new()));
            let received = shipped.clone();
            let executor = cairn_common::task::spawn(async move {
                while let Some(message) = machine.recv().await {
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
                            received.lock().unwrap().push(
                                batch
                                    .files
                                    .iter()
                                    .find(|file| file.env == "CAIRN_CHECK_CHANGED_FILES")
                                    .map(|file| file.contents.clone()),
                            );
                            let outcome =
                                passed_batch(&request, &batch.items[0].header, generation);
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
            });

            let Armed::Wave {
                head, filed, owed, ..
            } = arm_on_pr_artifact(&f.orch, "j").await.unwrap()
            else {
                panic!("the PR artifact arms a handoff wave");
            };
            assert_eq!(head, judged);
            let suites = |requests: &[FiledRequest]| {
                requests
                    .iter()
                    .map(|request| request.suite.clone())
                    .collect::<Vec<_>>()
            };
            assert_eq!(suites(&filed), vec!["heavy"]);
            assert_eq!(
                suites(&owed),
                vec!["fmt"],
                "the write lane is owed at handoff"
            );
            let requests: Vec<&FiledRequest> = filed.iter().chain(&owed).collect();
            let ids: Vec<String> = requests.iter().map(|request| request.id.clone()).collect();
            settle_all(&f.local, &ids).await;

            f.orch
                .invalidate_node_check_status("j", "test-base-relative-lanes-settled");
            let statuses = cairn_core::execution::checks_status::node_check_statuses_at_head(
                &f.orch, "j", &head,
            )
            .await
            .unwrap();
            for request in &requests {
                let row = load_request(&f.local, "p", &request.id)
                    .await
                    .unwrap()
                    .unwrap();
                let Some(CheckRequestAnswer::Complete { result }) =
                    CheckRequestAnswer::of_settled(&row)
                else {
                    panic!("{} settled without a verdict: {row:?}", request.suite);
                };
                assert!(result.passed && result.no_verdict.is_none(), "{row:?}");
                let lane = statuses
                    .iter()
                    .find(|status| status.name == request.suite)
                    .unwrap();
                assert_eq!(
                    lane.state,
                    cairn_core::execution::checks_status::NodeCheckState::Passed,
                    "{} at {}: the request keyed {} ({lane:?})",
                    request.suite,
                    short(&head),
                    result.input_hash,
                );
            }

            let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
                &f.orch, &f.local, "j", &head, &head,
            )
            .await;
            assert_eq!(snapshot["unverified"], serde_json::json!([]), "{snapshot}");
            let fmt = snapshot["systematicChecks"]
                .as_array()
                .unwrap()
                .iter()
                .find(|lane| lane["name"] == "fmt")
                .unwrap();
            assert_eq!(fmt["state"], "passed", "{snapshot}");
            assert_eq!(
                *shipped.lock().unwrap(),
                vec![Some(own_files.to_string()); 2],
                "each lane is sent the branch's own files"
            );
            executor.abort();
        }
    });
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn only_a_commit_the_node_owns_is_measured_from_the_nodes_base() {
    use cairn_core::execution::checks::manual::{self, classify_manual_check_revision};
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let f = fixture_with(&bin, BASE_RELATIVE_CONTRACT).await;
    git(&f.repo, &["branch", "agent/parent", &f.main]);
    let advanced = commit(&f.repo, &[("a/w", "main moved")], "main advance");
    git(&f.repo, &["tag", "release", &advanced]);
    f.import();
    f.local
        .execute(
            "UPDATE jobs SET base_branch='agent/parent' WHERE id='j'",
            (),
        )
        .await
        .unwrap();

    async fn measured(
        f: &Fixture,
        revision: &str,
        request: Option<u64>,
    ) -> (String, Option<String>) {
        let row = manual::load_manual_job_row(&f.local, "j").await.unwrap();
        let revision = classify_manual_check_revision(&f.orch, "j", revision)
            .await
            .unwrap();
        let coordinate =
            manual::capture_manual_check_coordinate(&f.orch, &row, revision, "fmt", request)
                .await
                .unwrap();
        (coordinate.attribution_label, coordinate.attribution_commit)
    }
    let default = ("main".to_string(), None);
    let own = ("agent/parent".to_string(), Some(f.main.clone()));

    assert_eq!(measured(&f, &f.agent, None).await, own);
    for other in ["main", "release", advanced.as_str()] {
        assert_eq!(measured(&f, other, None).await, default, "{other}");
    }

    f.local
        .execute(
            "INSERT INTO branch_advance_acceptances(id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
               VALUES('carry-1','p','store',?1,'earlier',?2,'agent/parent',?3,'op','[]','[]','accepted',1)",
            (AGENT_BRANCH, f.agent.clone(), f.main.clone()),
        )
        .await
        .unwrap();
    git(&f.repo, &["update-ref", "refs/heads/main", &f.agent]);
    f.import();
    assert_eq!(measured(&f, "main", None).await, default);
    assert_eq!(measured(&f, &f.agent, None).await, own);

    for (id, spec, expected) in [
        ("redriven-main", "main", &default),
        ("redriven-commit", f.agent.as_str(), &own),
    ] {
        f.local
            .execute(
                "INSERT INTO check_requests(id,project_id,suite,revision_spec,subject_job_id,consumer,requester_ref,requester_job_id,
                    priority,state,commit_sha,open_key,accepted_at_ms,state_since_ms,updated_ms)
                 VALUES(?1,'p','fmt',?2,'j','requested',?3,'j','review_check','running',?4,?1,1,1,1)",
                (id, spec, HOME, f.agent.clone()),
            )
            .await
            .unwrap();
        let number = f
            .local
            .query_opt(
                "SELECT number FROM check_requests WHERE id=?1",
                (id,),
                |row| row.i64(0),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            &measured(&f, &f.agent, Some(number as u64)).await,
            expected,
            "{id}"
        );
    }
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(true, RUST_TESTS_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_lint_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(true, RUST_LINT_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_lint_request_answers_the_branch_head_over_an_inherited_finding() {
    related_wave_fixture(
        true,
        RelatedLane {
            inherited_finding: Some("clippy|clippy::fixture|a/x|inherited from the base"),
            ..RUST_LINT_LANE
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn related_frontend_request_answers_the_branch_head_and_review_lane() {
    related_wave_fixture(
        true,
        RelatedLane {
            suite: "frontend-tests",
            definition: "command: bun run test:frontend:scoped
    fullCommand: bun run test:frontend
    baseRelative: true",
            executed: "bun run test:frontend:scoped",
            full_command: None,
            parser: "vitest",
            parsed_selection: "filtered",
            names_selection: true,
            inherited_finding: None,
        },
    );
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_review_observation_answers_the_settled_branch_head() {
    related_wave_fixture(false, RUST_TESTS_LANE);
}

#[test]
#[serial_test::serial(jj)]
fn related_rust_review_observation_answers_a_check_verdict_gate() {
    related_wave_fixture(
        false,
        RelatedLane {
            parsed_selection: "full",
            ..RUST_TESTS_LANE
        },
    );
}

#[derive(Clone, Copy)]
struct RelatedLane {
    suite: &'static str,
    definition: &'static str,
    executed: &'static str,
    full_command: Option<&'static str>,
    parser: &'static str,
    parsed_selection: &'static str,
    names_selection: bool,
    inherited_finding: Option<&'static str>,
}

const RUST_LINT_LANE: RelatedLane = RelatedLane {
    suite: "rust-lint",
    definition: "command: bun run check:rust
    fullCommand: CAIRN_CHECK_RAW=1 bun run check:rust",
    executed: "bun run check:rust",
    full_command: Some("CAIRN_CHECK_RAW=1"),
    parser: "rust-lint",
    parsed_selection: "unknown",
    names_selection: false,
    inherited_finding: None,
};

const RUST_TESTS_LANE: RelatedLane = RelatedLane {
    suite: "rust-tests",
    definition: "command: bun run test:rust {changedFiles}",
    executed: "bun run test:rust a/x",
    full_command: None,
    parser: "nextest",
    parsed_selection: "filtered",
    names_selection: true,
    inherited_finding: None,
};

fn related_wave_fixture(manual_first: bool, lane: RelatedLane) {
    use cairn_common::executor_protocol::{CellOutcome, ExecutorMessage, ProcessBatchItemOutcome};
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_core::execution::checks::manual::{
        classify_manual_check_revision, resolve_manual_check_contract_snapshot,
    };
    use cairn_core::execution::checks::CheckConsumer;
    use cairn_core::execution::checks_turn_end::TURN_END_EFFECTIVE_ENV;
    use cairn_fleet::check_declaration::RequestedSelection;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    cairn_core::stack_headroom::within_budget("related check request", move || async move {
        let RelatedLane {
            suite,
            definition,
            parsed_selection,
            ..
        } = lane;
        let f = fixture_with(
            &bin,
            &format!(
                "checks:
  {suite}:
    {definition}
    executor: {{requiredToolchains: [bun]}}
    when: review
    policy: gate
    impact: [a/**]
"
            ),
        )
        .await;
        let head = &f.agent;
        let revision = classify_manual_check_revision(&f.orch, "j", head)
            .await
            .unwrap();
        let contract = resolve_manual_check_contract_snapshot(
            &f.orch,
            "j",
            suite,
            revision,
            None,
            None,
            RequestedSelection::Related,
        )
        .await
        .unwrap();
        assert_eq!(contract.change.base, f.main);
        assert_eq!(contract.plan.command, lane.executed);
        assert_eq!(
            contract.related.as_ref().map(|related| related.files),
            lane.names_selection.then_some(1)
        );
        use cairn_checks::selection::{
            effective_verdict_environment_hash, plan_checks, turn_end_plans,
        };
        use cairn_core::execution::checks_turn_end::turn_end_input_hashes;
        use cairn_core::execution::inputs::{ResolvedInputs, TreeBlobs, TreeSnapshot};

        let runtime = cairn_checkenv::expected_toolchain_identity_in(&f.repo);
        let change = &contract.change;
        let entries =
            cairn_core_base::jj::tree_entries(&change.jj, &change.repository, head).unwrap();
        let blobs = TreeBlobs {
            jj: &change.jj,
            repository: &change.repository,
        };
        let checks = HashMap::from([(suite.to_string(), contract.configured_check.clone())]);
        let inputs = ResolvedInputs::resolve(
            &checks,
            &HashMap::new(),
            &TreeSnapshot::new(Some(&entries), &blobs),
        );
        let plans = turn_end_plans(
            plan_checks(&checks, &inputs, &change.changed, &runtime),
            &checks,
        );
        let hashes = turn_end_input_hashes(
            &checks,
            &plans,
            &inputs,
            Some(&entries),
            &contract.context.tree_hash,
            change.basis(),
        );
        let candidate: Vec<_> = plans
            .into_iter()
            .map(|plan| {
                let key = hashes[&plan.name].clone();
                (plan, key)
            })
            .collect();
        let [(review_plan, review_key)] = candidate.as_slice() else {
            panic!("expected one review candidate");
        };
        assert_eq!(review_key, &contract.context.input_hash);
        let review_environment =
            effective_verdict_environment_hash(review_plan, TURN_END_EFFECTIVE_ENV);
        let mut lint_findings = serde_json::json!({"tree": []});
        if let Some(finding) = lane.inherited_finding {
            let base = change
                .base_findings
                .as_ref()
                .and_then(|baselines| baselines.for_check(suite))
                .unwrap();
            land_base_finding(&f, suite, base, finding).await;
            lint_findings = serde_json::json!({
                "tree": [finding],
                "baseline": {
                    "base": base.base, "commit": base.commit, "tree": base.tree,
                    "inputHash": base.input_hash, "inherited": 1, "resolved": 0
                }
            });
        }
        crate::execution::arm(&f.orch);
        let grants = Arc::new(AtomicUsize::new(0));
        let machine_grants = grants.clone();
        let submitted = Arc::new(std::sync::Mutex::new(Vec::<String>::new()));
        let machine_submitted = submitted.clone();
        let (sender, mut machine) = tokio::sync::mpsc::unbounded_channel();
        let generation = f
            .orch
            .fleet
            .attach_executor_with_toolchains(sender, &["bun"]);
        let fleet = f.orch.fleet.clone();
        let executor_id = cairn_core::internal::fleet::COLOCATED_EXECUTOR_ID;
        fleet.announce_room_for_test(executor_id, generation);
        let executor = cairn_common::task::spawn(async move {
            while let Some(message) = machine.recv().await {
                match message {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        fleet.handle_executor_message(
                            executor_id,
                            generation,
                            ExecutorMessage::Claim { entry_id },
                        );
                    }
                    ExecutorMessage::Granted {
                        request,
                        batch: Some(batch),
                        ..
                    } => {
                        machine_grants.fetch_add(1, Ordering::Relaxed);
                        let item = &batch.items[0];
                        machine_submitted.lock().unwrap().push(format!("{item:?}"));
                        let mut outcome = passed_batch(&request, &item.header, generation);
                        let CellOutcome::Completed { output, .. } = &mut outcome else {
                            unreachable!()
                        };
                        let mut items: Vec<ProcessBatchItemOutcome> =
                            serde_json::from_str(output).unwrap();
                        items[0].toolchain_fingerprint = Some(runtime.clone());
                        items[0].verdict_platform = Some(std::env::consts::OS.into());
                        items[0].verdict_arch = Some(std::env::consts::ARCH.into());
                        items[0].verdict_environment_hash =
                            Some(cairn_checkenv::verdict_environment_hash(
                                item.verdict_environment_names.clone(),
                                |name| std::env::var(name).ok(),
                            ));
                        let artifact = if lane.parser == "rust-lint" {
                            serde_json::json!({
                                "schemaVersion": 1, "parser": lane.parser, "complete": true,
                                "selection": parsed_selection, "undeclaredSkips": 0,
                                "tests": [], "failures": [], "report": "ok",
                                "lintFindings": lint_findings
                            })
                        } else {
                            serde_json::json!({
                                "schemaVersion": 1, "parser": lane.parser, "complete": true,
                                "selection": parsed_selection, "undeclaredSkips": 0,
                                "tests": [{
                                    "id": "fixture::passes", "status": "passed", "durationMs": 1,
                                    "attempts": 1, "retried": false, "flaky": false
                                }]
                            })
                        };
                        items[0].body = format!(
                            "{}{artifact}",
                            cairn_fleet::check_declaration::RESULT_ARTIFACT_JSON_MARKER,
                        );
                        *output = serde_json::to_string(&items).unwrap();
                        fleet.handle_executor_message(
                            executor_id,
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
        });
        if !manual_first {
            run_related_review_wave(&f, suite, review_key).await;
            assert_eq!(grants.load(Ordering::Relaxed), 1);
            let (recorded_key, recorded_environment, reusable) = f
                .local
                .query_one(
                    "SELECT input_hash, verdict_environment_hash, reusable
                     FROM check_result_observations WHERE commit_sha=?1 AND check_name=?2
                       AND cadence='review'",
                    (head.clone(), suite.to_owned()),
                    |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
                )
                .await
                .unwrap();
            assert_eq!(&recorded_key, review_key);
            assert_eq!(recorded_environment, review_environment);
            assert_eq!(reusable, 1);
            assert_related_head_passes(&f, suite, &recorded_key).await;
            let template_key = turn_end_input_hashes(
                &checks,
                &[],
                &inputs,
                Some(&entries),
                &contract.context.tree_hash,
                change.basis(),
            )
            .remove(suite)
            .unwrap();
            assert_gate_reads_related_and_template_keys(
                &f,
                &recorded_key,
                &template_key,
                parsed_selection == "full",
            )
            .await;
            executor.abort();
            return;
        }
        let filed = requests::file_check_request(
            &f.orch,
            requests::CheckRequestSpec {
                consumer: CheckConsumer::Requested,
                cadence: None,
                priority: CellPriority::ReviewCheck,
                project_id: "p".into(),
                project_key: "proj".into(),
                suite: suite.into(),
                revision: Some(head.clone()),
                subject_job_id: "j".into(),
                placement: None,
                retry: false,
                requester_ref: HOME.into(),
                requester_job_id: Some("j".into()),
                selection: RequestedSelection::Related,
                paced_origin: false,
            },
        )
        .await
        .unwrap();
        settle_all(&f.local, std::slice::from_ref(&filed.id)).await;
        assert_eq!(disposition(&f.local, &filed).await, "fresh");
        let row = load_request(&f.local, "p", &filed.id)
            .await
            .unwrap()
            .unwrap();
        let observation = row.observation_id.unwrap();
        let keys = f
            .local
            .query_one(
                "SELECT r.input_hash, r.reuse_environment_hash, o.input_hash,
                    o.verdict_environment_hash, o.reusable
             FROM check_requests r JOIN check_result_observations o ON o.id=r.observation_id
             WHERE r.id=?1 AND o.id=?2 AND o.cadence='manual'",
                (filed.id.clone(), observation.clone()),
                |row| {
                    Ok((
                        row.text(0)?,
                        row.text(1)?,
                        row.text(2)?,
                        row.text(3)?,
                        row.i64(4)?,
                    ))
                },
            )
            .await
            .unwrap();
        assert_eq!(keys.0, contract.context.input_hash);
        assert_eq!(keys.0, keys.2);
        assert_eq!(keys.1, review_environment);
        assert_eq!(keys.1, keys.3);
        assert_eq!(keys.4, i64::from(lane.inherited_finding.is_none()));

        {
            let submitted = submitted.lock().unwrap();
            let [item] = submitted.as_slice() else {
                panic!("expected one submitted lane: {submitted:?}");
            };
            assert!(item.contains(lane.executed), "{item}");
            assert!(
                lane.full_command.is_none_or(|full| !item.contains(full)),
                "{item}"
            );
        }

        assert_related_head_passes(&f, suite, &keys.0).await;
        assert_eq!(grants.load(Ordering::Relaxed), 1);
        if lane.inherited_finding.is_some() {
            executor.abort();
            return;
        }
        run_related_review_wave(&f, suite, &keys.0).await;
        assert_eq!(
            grants.load(Ordering::Relaxed),
            1,
            "the actual review wave must not submit the covered lane"
        );
        executor.abort();
    });
}

async fn land_base_finding(
    f: &Fixture,
    suite: &str,
    base: &cairn_checks::lint_baseline::LintBaselineTransport,
    finding: &str,
) {
    let document = serde_json::json!({
        "schemaVersion": 1, "parser": "rust-lint", "complete": true,
        "selection": "unknown", "passed": 0, "failed": 0, "skipped": 0,
        "failures": [], "lintFindings": { "tree": [finding] }
    });
    f.local
        .execute(
            "INSERT INTO check_result_cache(project_id, tree_hash, input_hash, check_name,
                    environment_fingerprint, exit_code, passed, output_tail, duration_ms, ran_at,
                    target_results_json, verdict_platform)
             VALUES ('p', ?1, ?2, ?3, 'env-base', 1, 0, '', 1, 1, ?4, ?5)",
            (
                base.tree.clone(),
                base.input_hash.clone(),
                suite.to_owned(),
                document.to_string(),
                cairn_checks::check_identity::gating_platform().to_string(),
            ),
        )
        .await
        .unwrap();
}

async fn check_gate(f: &Fixture, verdict: &str) -> GateOutcome {
    let clause = serde_json::from_value(serde_json::json!({
        "fact": "check_verdict", "check": "rust-tests",
        "issue": "cairn://p/proj/7", "verdict": verdict,
    }))
    .unwrap();
    CheckVerdictFact
        .resolve(&GateContext::new(&f.orch, 0), &clause)
        .await
        .unwrap()
}

async fn rekey_cached_verdict(f: &Fixture, from: &str, to: &str) {
    let moved = f
        .local
        .execute(
            "UPDATE check_result_cache SET input_hash=?2
              WHERE input_hash=?1 AND check_name='rust-tests'",
            (from.to_owned(), to.to_owned()),
        )
        .await
        .unwrap();
    assert_eq!(moved, 1);
}

async fn assert_gate_reads_related_and_template_keys(
    f: &Fixture,
    related: &str,
    template: &str,
    eligible: bool,
) {
    assert_ne!(related, template);
    let when_eligible = |outcome| {
        if eligible {
            outcome
        } else {
            GateOutcome::NoEvidence
        }
    };
    let satisfied = when_eligible(GateOutcome::Satisfied);
    let refuted = when_eligible(GateOutcome::Refuted);
    assert_eq!(check_gate(f, "passed").await, satisfied);
    assert_eq!(check_gate(f, "failed").await, refuted);

    rekey_cached_verdict(f, related, "another-input").await;
    assert_eq!(check_gate(f, "passed").await, GateOutcome::NoEvidence);
    rekey_cached_verdict(f, "another-input", template).await;
    assert_eq!(check_gate(f, "passed").await, satisfied);

    f.local
        .execute("UPDATE jobs SET base_branch='no-such-base'", ())
        .await
        .unwrap();
    assert_eq!(
        check_gate(f, "passed").await,
        satisfied,
        "an unknown base still reads the configured command's key"
    );
    rekey_cached_verdict(f, template, related).await;
    assert_eq!(
        check_gate(f, "passed").await,
        GateOutcome::NoEvidence,
        "an unknown base forms no related key"
    );
}

async fn run_related_review_wave(f: &Fixture, suite: &str, key: &str) {
    use cairn_core::execution::checks_turn_end::{
        request_turn_end_attempt, run_turn_end_checks, transition_turn_end_attempt,
    };

    let attempt = request_turn_end_attempt(&f.orch, "j").unwrap();
    transition_turn_end_attempt(&f.orch, "j", &attempt, "claimed", None).unwrap();
    let slot = f.orch.try_begin_turn_end_checks("j", &attempt).unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(30),
        run_turn_end_checks(f.orch.clone(), "j".into(), slot),
    )
    .await
    .expect("the turn-end wave settles");
    let (wave_key, reason) = f
        .local
        .query_one(
            "SELECT json_extract(plan_json, '$.inputHashes.' || ?2), reason
             FROM turn_end_check_attempts WHERE id = ?1",
            (attempt, suite.to_owned()),
            |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(wave_key.as_deref(), Some(key), "{reason:?}");
}

async fn assert_related_head_passes(f: &Fixture, suite: &str, expected_key: &str) {
    use cairn_core::execution::checks_status::{node_check_statuses_at_head, NodeCheckState};

    let head = &f.agent;
    let statuses = node_check_statuses_at_head(&f.orch, "j", head)
        .await
        .unwrap();
    let [range] = f
        .orch
        .node_check_status_cache
        .remembered_ranges()
        .try_into()
        .unwrap();
    assert_eq!(
        range.input_hashes.get(suite).map(String::as_str),
        Some(expected_key)
    );
    let lane = statuses.iter().find(|lane| lane.name == suite).unwrap();
    assert_eq!(lane.state, NodeCheckState::Passed, "{lane:?}");
    let snapshot = cairn_core::merge_requests::lane_snapshot::lane_snapshot_for_test(
        &f.orch, &f.local, "j", head, head,
    )
    .await;
    assert!(
        snapshot["systematicChecks"]
            .as_array()
            .unwrap()
            .iter()
            .any(|lane| lane["name"] == suite && lane["state"] == "passed"),
        "{snapshot}"
    );
}
