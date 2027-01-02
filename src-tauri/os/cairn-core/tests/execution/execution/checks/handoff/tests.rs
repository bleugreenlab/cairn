use super::fixture::{
    disposition, fixture, fixture_with, settle_all, Fixture, AGENT_BRANCH, BASE_RELATIVE_CONTRACT,
    BATCH_CONTRACT, HOME,
};
use cairn_core::config::project_settings::{BatchCadenceContext, CheckCommand};
use cairn_core::execution::checks::batch_context::testing::set_context;
use cairn_core::execution::checks::handoff::{
    arm_on_pr_artifact, batch_suites, carried_head_suites, file_carried_head_lanes, handoff_suites,
    owed_write_lanes, plan_batch_suite, plan_suite, requester_label, settled_at_head,
    standing_request, Armed, Carries, Refile, SuitePlan, BATCH, CARRIED, HANDOFF,
};
use cairn_core::execution::checks::requests;
use cairn_core::execution::checks::requests::testing::{commit, passed_batch};
use cairn_core::execution::checks::requests::{load_request, CheckRequestRow, FiledRequest};
use cairn_core_base::storage::RowExt as _;
use cairn_fleet::handle::{CoreFleetExt as _, DispatchFleetExt as _, ListenerFleetExt as _};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

fn checks(yaml: &str) -> HashMap<String, CheckCommand> {
    serde_yaml::from_str(yaml).unwrap()
}

const CADENCES: &str = "
w: {command: w, when: write}
r: {command: r, when: review}
h: {command: h, when: handoff}
b: {command: b, when: batch}
m: {command: m, when: main, mainCadence: {platforms: [linux], notify: testing}}
";

const OFF: BatchCadenceContext = BatchCadenceContext {
    batched_merge_enabled: false,
    is_batch_issue: false,
};
const MEMBER: BatchCadenceContext = BatchCadenceContext {
    batched_merge_enabled: true,
    is_batch_issue: false,
};
const BATCH_ISSUE: BatchCadenceContext = BatchCadenceContext {
    batched_merge_enabled: true,
    is_batch_issue: true,
};

#[test]
fn a_handoff_files_only_handoff_suites_and_a_carried_head_only_write_suites() {
    let checks = checks(CADENCES);
    for (context, handoff, batch) in [
        (OFF, vec!["b", "h"], vec![]),
        (MEMBER, vec!["h"], vec![]),
        (BATCH_ISSUE, vec!["h"], vec!["b"]),
    ] {
        assert_eq!(handoff_suites(&checks, context, None), handoff);
        assert_eq!(batch_suites(&checks, context, None), batch);
    }
    assert_eq!(
        carried_head_suites(&checks, None),
        vec!["w"],
        "a base-advance replay never re-arms a handoff suite"
    );
    let none_apply = HashSet::new();
    assert!(handoff_suites(&checks, OFF, Some(&none_apply)).is_empty());
    assert!(batch_suites(&checks, BATCH_ISSUE, Some(&none_apply)).is_empty());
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
        kept_for_heads: Vec::new(),
        compile_hold: None,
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
fn an_unfiled_submission_is_answered_only_by_settled_lanes_at_its_own_head() {
    let row = |commit: &str, state: &str| open_row("lane", "rust-tests", Some(commit), state);
    for (rows, answered) in [
        (vec![], false),
        (vec![row("new", "running")], false),
        (vec![row("new", "recorded")], true),
        (vec![row("old", "recorded")], false),
        (vec![row("old", "lost")], false),
        (vec![row("new", "running"), row("old", "recorded")], false),
    ] {
        assert_eq!(
            settled_at_head(&rows, "rust-tests", "new"),
            answered,
            "{rows:?}"
        );
    }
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
    use cairn_checks::status::lane::{test_status, NodeCheckState, WaveCadence};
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

#[test]
fn a_head_is_answered_by_its_own_lane_or_the_one_filing_kept() {
    let row = |id: &str, commit: &str, state: &str| open_row(id, "s", Some(commit), state);
    let kept = |state: &str, head: &str| CheckRequestRow {
        kept_for_heads: vec![head.into()],
        ..row("kept", "old", state)
    };
    for (rows, expected) in [
        (vec![], None),
        (vec![kept("running", "new")], Some(("kept", true))),
        (vec![kept("lost", "new")], Some(("kept", true))),
        (vec![kept("running", "another")], Some(("kept", false))),
        (
            vec![row("never-kept", "old", "running")],
            Some(("never-kept", false)),
        ),
        (
            vec![row("never-kept", "old", "lost")],
            Some(("never-kept", false)),
        ),
        (
            vec![row("newer", "other", "lost"), kept("running", "new")],
            Some(("kept", true)),
        ),
        (
            vec![row("at-head", "new", "lost"), kept("queued", "new")],
            Some(("kept", true)),
        ),
        (
            vec![row("at-head", "new", "queued"), kept("running", "new")],
            Some(("at-head", true)),
        ),
        (
            vec![row("at-head", "new", "lost"), kept("lost", "new")],
            Some(("at-head", true)),
        ),
    ] {
        assert_eq!(
            standing_request(&rows, "s", "new").map(|(row, answers)| (row.id.as_str(), answers)),
            expected,
            "{rows:?}"
        );
    }
}

#[test]
fn a_lane_being_cancelled_is_neither_kept_nor_cancelled_again() {
    let rows = vec![CheckRequestRow {
        cancel_requested_by: Some("someone".into()),
        ..open_row("cancelling", "s", Some("old"), "running")
    }];
    assert_eq!(
        plan_suite(&rows, "s", "new", Refile::Open, |_| false),
        SuitePlan::File { supersede: vec![] }
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn an_older_lane_answers_a_head_only_once_filing_has_kept_it() {
    use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
    use cairn_core::execution::checks_status::node_check_statuses_at_head;
    use cairn_core_base::jj::testing::git;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };

    async fn request(f: &Fixture, id: &str, cadence: &str, at: &str, state: &str, ms: i64) {
        f.local
            .execute(
                "INSERT INTO check_requests(id,project_id,suite,subject_job_id,consumer,requester_ref,
                    requester_job_id,priority,state,commit_sha,open_key,accepted_at_ms,state_since_ms,
                    updated_ms,cadence)
                 VALUES(?1,'p','heavy','j','requested',?2,'j','review_check',?3,?4,
                    CASE WHEN ?3='running' THEN ?1 END,?5,?5,?5,?6)",
                (id, requester_label(cadence, HOME), state, at, ms, cadence),
            )
            .await
            .unwrap();
    }
    async fn carry(f: &Fixture, step: i64, before: &str, after: &str) {
        f.local
            .execute_script(format!(
                "INSERT INTO branch_advance_acceptances
                   (id,project_id,store_path,branch,head_before,head_after,base_branch,base_commit,
                    captured_operation,dropped_commits_json,inherited_drops_json,status,created_at)
                   VALUES('carry-{step}','p','store','{AGENT_BRANCH}','{before}','{after}','main',
                    '{base}','op','[]','[]','accepted',{step});
                 INSERT INTO replay_comparisons
                   (project_id,store_path,bookmark,before_commit,after_commit,outcome,observed_ms,
                    regenerable_only)
                   VALUES('p','store','{AGENT_BRANCH}','{before}','{after}','unchanged',{step},0);",
                base = f.main,
            ))
            .await
            .unwrap();
    }
    fn unread_work(f: &Fixture, content: &str) -> String {
        git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
        let head = commit(&f.repo, &[("b/y", content)], "work the suite does not read");
        git(&f.repo, &["checkout", "-q", "main"]);
        f.import();
        head
    }
    async fn lose_first(f: &Fixture) {
        f.local
            .execute(
                "UPDATE check_requests SET state='lost',state_since_ms=20,open_key=NULL
                  WHERE id='first'",
                (),
            )
            .await
            .unwrap();
    }
    async fn file(f: &Fixture) -> Vec<String> {
        let Armed::Wave { filed, .. } = arm_on_pr_artifact(&f.orch, "j").await.unwrap() else {
            panic!("the head arms its wave");
        };
        for request in &filed {
            requests::forget_driver_for_test(&request.id);
        }
        filed.into_iter().map(|request| request.suite).collect()
    }
    async fn heavy(f: &Fixture, head: &str) -> NodeCheckStatus {
        node_check_statuses_at_head(&f.orch, "j", head)
            .await
            .expect("the head's lanes read")
            .into_iter()
            .find(|lane| lane.name == "heavy")
            .unwrap()
    }

    for (context, cadence) in [(OFF, HANDOFF), (BATCH_ISSUE, BATCH)] {
        for ends_before_filing in [false, true] {
            let case = format!("{cadence} ends_before_filing={ends_before_filing}");
            let f = fixture_with(&bin, BATCH_CONTRACT).await;
            let _held_drivers = requests::probe_preparation_for_test(&f.orch);
            set_context(&f.orch, "j", context);
            let head = unread_work(&f, "3");
            carry(&f, 1, &f.agent, &head).await;
            let mut tip = head.clone();
            request(&f, "first", cadence, &f.agent, "running", 5).await;
            let unfiled = heavy(&f, &head).await;
            assert_eq!(unfiled.state, NodeCheckState::NotApplicable, "{case}");

            if ends_before_filing {
                lose_first(&f).await;
                assert!(!requests::keep_for_head(&f.local, "first", &head)
                    .await
                    .unwrap());
                let lane = heavy(&f, &head).await;
                assert_eq!(
                    lane.state,
                    NodeCheckState::NotApplicable,
                    "{case}: filing never kept it: {lane:?}"
                );
            } else {
                let filed = file(&f).await;
                assert!(!filed.contains(&"heavy".to_string()), "{case}: {filed:?}");
                request(&f, "elsewhere", cadence, &f.main, "lost", 6).await;
                let lane = heavy(&f, &head).await;
                assert_eq!(
                    lane.state,
                    NodeCheckState::Running,
                    "{case}: a newer ended request does not hide the kept one: {lane:?}"
                );
                tip = unread_work(&f, "4");
                carry(&f, 2, &head, &tip).await;
                let filed = file(&f).await;
                assert!(!filed.contains(&"heavy".to_string()), "{case}: {filed:?}");
                for kept_for in [&head, &tip] {
                    let lane = heavy(&f, kept_for).await;
                    assert_eq!(
                        lane.state,
                        NodeCheckState::Running,
                        "{case}: kept for both heads: {lane:?}"
                    );
                }
                assert!(requests::keep_for_head(&f.local, "first", &head)
                    .await
                    .unwrap());
                lose_first(&f).await;
                for kept_for in [&head, &tip] {
                    let lane = heavy(&f, kept_for).await;
                    assert!(
                        lane.submission_ended_without_verdict(),
                        "{case}: kept, then lost: {lane:?}"
                    );
                }
            }

            let filed = file(&f).await;
            assert!(filed.contains(&"heavy".to_string()), "{case}: {filed:?}");
            let lane = heavy(&f, &tip).await;
            assert!(lane.has_open_request(), "{case}: its replacement: {lane:?}");
        }
    }
}

#[test]
fn a_main_advance_never_supersedes_a_batch_lane() {
    let set = |heads: &[&str]| heads.iter().map(|head| head.to_string()).collect();
    let unchanged = Carries {
        unchanged: set(&["old"]),
        all: set(&["old"]),
    };
    let changed = Carries {
        unchanged: HashSet::new(),
        all: set(&["old"]),
    };
    let running = vec![open_row("wave", "heavy", Some("old"), "running")];
    match plan_batch_suite(&running, "heavy", "new", &unchanged) {
        SuitePlan::Keep { running, supersede } => {
            assert_eq!(running.id, "wave");
            assert!(supersede.is_empty());
        }
        other => panic!("an unchanged carry keeps the wave: {other:?}"),
    }
    assert_eq!(
        plan_batch_suite(&running, "heavy", "new", &changed),
        SuitePlan::File { supersede: vec![] },
        "a changed carry files a new lane and lets the old one finish"
    );
    let SuitePlan::File { supersede } =
        plan_batch_suite(&running, "heavy", "new", &Carries::default())
    else {
        panic!("the batch's own new work needs its own lane");
    };
    assert_eq!(ids(&supersede), vec!["wave"]);

    let recorded = vec![open_row("wave", "heavy", Some("old"), "recorded")];
    assert_eq!(
        plan_batch_suite(&recorded, "heavy", "new", &unchanged),
        SuitePlan::AlreadyAtHead
    );
    assert_eq!(
        plan_batch_suite(&recorded, "heavy", "new", &changed),
        SuitePlan::File { supersede: vec![] }
    );
}

#[tokio::test]
#[serial_test::serial(jj)]
async fn a_batch_suite_runs_whole_on_the_batch_and_outlives_every_main_advance() {
    use cairn_core_base::jj::testing::git;
    use cairn_fleet::check_declaration::RequestedSelection;
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let filed_as = |rows: &[CheckRequestRow]| {
        let mut lanes: Vec<_> = rows
            .iter()
            .map(|row| {
                (
                    row.suite.clone(),
                    row.cadence.clone().unwrap(),
                    row.selection,
                )
            })
            .collect();
        lanes.sort_by(|left, right| left.0.cmp(&right.0));
        lanes
    };
    let lane =
        |suite: &str, cadence: &str, selection| (suite.to_string(), cadence.to_string(), selection);
    let light = lane("light", HANDOFF, RequestedSelection::Related);
    for (context, expected) in [
        (
            OFF,
            vec![
                lane("heavy", HANDOFF, RequestedSelection::Related),
                light.clone(),
            ],
        ),
        (MEMBER, vec![light.clone()]),
        (
            BATCH_ISSUE,
            vec![
                lane("heavy", BATCH, RequestedSelection::Full),
                light.clone(),
            ],
        ),
    ] {
        let f = fixture_with(&bin, BATCH_CONTRACT).await;
        let _held_drivers = requests::probe_preparation_for_test(&f.orch);
        set_context(&f.orch, "j", context);
        let Armed::Wave { filed, .. } = arm_on_pr_artifact(&f.orch, "j").await.unwrap() else {
            panic!("a PR artifact arms its wave");
        };
        for request in &filed {
            requests::forget_driver_for_test(&request.id);
        }
        assert_eq!(filed_as(&f.rows_of("j").await), expected, "{context:?}");
        if context != BATCH_ISSUE {
            continue;
        }
        let wave = f
            .rows_of("j")
            .await
            .into_iter()
            .find(|row| row.suite == "heavy")
            .unwrap();
        let mut before = f.agent.clone();
        for (step, outcome, open) in [(1, "unchanged", 1), (2, "changed", 2)] {
            commit(&f.repo, &[("a/w", &format!("main {step}"))], "main advance");
            git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
            git(&f.repo, &["rebase", "-q", "main"]);
            git(&f.repo, &["checkout", "-q", "main"]);
            f.import();
            let after = cairn_core::execution::cache::resolve_job_logical_head(&f.orch, "j")
                .await
                .unwrap();
            f.local
                .execute_script(format!(
                    "INSERT INTO branch_advance_acceptances
                       (id,project_id,store_path,branch,head_before,head_after,base_branch,
                        base_commit,captured_operation,dropped_commits_json,
                        inherited_drops_json,status,created_at)
                     VALUES('carry-{step}','p','store','{AGENT_BRANCH}','{before}','{after}',
                        'main','base','op','[]','[]','accepted',{step});
                     INSERT INTO replay_comparisons
                       (project_id,store_path,bookmark,before_commit,after_commit,outcome,
                        observed_ms,regenerable_only)
                     VALUES('p','store','{AGENT_BRANCH}','{before}','{after}','{outcome}',
                        {step},0);"
                ))
                .await
                .unwrap();
            let Armed::Wave { filed, .. } = arm_on_pr_artifact(&f.orch, "j").await.unwrap() else {
                panic!("a carried head arms its wave");
            };
            for request in &filed {
                requests::forget_driver_for_test(&request.id);
            }
            let heavy: Vec<_> = f
                .rows_of("j")
                .await
                .into_iter()
                .filter(|row| row.suite == "heavy" && row.is_open())
                .collect();
            assert_eq!(heavy.len(), open, "{outcome}: {heavy:?}");
            assert!(
                heavy
                    .iter()
                    .any(|row| row.id == wave.id && row.cancel_requested_by.is_none()),
                "{outcome}: the first wave keeps running"
            );
            before = after;
        }

        git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
        let resubmitted = commit(&f.repo, &[("b/y", "3")], "work the suite does not read");
        git(&f.repo, &["checkout", "-q", "main"]);
        f.import();
        let Armed::Wave { filed, .. } = arm_on_pr_artifact(&f.orch, "j").await.unwrap() else {
            panic!("a resubmitted head arms its wave");
        };
        for request in &filed {
            requests::forget_driver_for_test(&request.id);
        }
        let filed: Vec<_> = filed.iter().map(|request| request.suite.as_str()).collect();
        assert!(
            filed.contains(&"heavy"),
            "the merge gate reads no lane from a head whose patch differs: {filed:?}"
        );
        let open: Vec<_> = f
            .rows_of("j")
            .await
            .into_iter()
            .filter(|row| row.suite == "heavy" && row.is_open())
            .map(|row| row.commit_sha)
            .collect();
        assert_eq!(open, vec![Some(resubmitted)]);
    }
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

    f.local
        .execute_script(
            "INSERT INTO merge_requests(id,job_id,project_id,title,source_branch,target_branch,opened_at,updated_at)
               VALUES('mr-member','member-job','p','PR','member','main',1,1);
             INSERT INTO batch_merge_members(id,project_id,merge_request_id,execution_id,job_id,
                    head_sha,merge_method,actor_kind,surface,notification_destination,enrolled_at,updated_at)
               SELECT 'member','p','mr-member',execution_id,id,'h1','squash','agent',
                      'agent-resource-write','',1,1 FROM jobs WHERE id = 'j';",
        )
        .await
        .unwrap();
    for armed in [
        arm_on_pr_artifact(orch, "j").await.unwrap(),
        file_carried_head_lanes(orch, "j").await.unwrap(),
    ] {
        assert!(matches!(armed, Armed::Batched), "{armed:?}");
    }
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
        f.orch
            .fleet
            .announce_room_for_test(cairn_config::fleet::COLOCATED_EXECUTOR_ID, generation);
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
                            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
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
                            cairn_config::fleet::COLOCATED_EXECUTOR_ID,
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
