use super::fixture::{fixture_on, Fixture, AGENT_BRANCH};
use cairn_checks::failure::{compile_failure, StoredCompileEvidence};
use cairn_checks::host::ChecksHost as _;
use cairn_checks::status::lane::{NodeCheckState, NodeCheckStatus};
use cairn_common::executor_protocol::ExecutorMessage;
use cairn_core::execution::checks::handoff::{arm_on_pr_artifact, Armed};
use cairn_core::execution::checks::requests::testing::{commit, passed_batch, row, spec};
use cairn_core::execution::checks::requests::{self, CheckRequestRow};
use cairn_core::execution::checks_base_compile::review::recheck_compile_holds;
use cairn_core_base::jj::testing::git;
use cairn_fleet::handle::{CoreFleetExt as _, DispatchFleetExt as _, ListenerFleetExt as _};
use std::collections::BTreeSet;
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

const SUITE: &str = "rust-tests";
const BROKEN: &str = "src-tauri/os/cairn-core/src/read.rs";
const COMMAND: &str = "cargo test --manifest-path src-tauri/Cargo.toml -p cairn-core";
const CARGO: &[&str] = &["bun", "cargo", "rust", "rustc"];

const CRATE: &[(&str, &str)] = &[
    (
        "src-tauri/Cargo.toml",
        "[workspace]\nmembers=['os/cairn-core']",
    ),
    (
        "src-tauri/os/cairn-core/Cargo.toml",
        "[package]\nname='cairn-core'\nversion='0.1.0'",
    ),
    ("src-tauri/os/cairn-core/src/lib.rs", "// crate"),
    (BROKEN, "// broken source"),
    ("src-tauri/Cargo.lock", "// lock"),
];

async fn broken_base(bin: &str) -> Fixture {
    let contract = format!(
        "checks:\n  {SUITE}:\n    command: {COMMAND}\n    when: handoff\n    impact: [src-tauri/**, b/**]\n    verdictPlatforms: [{}]\n",
        std::env::consts::OS
    );
    fixture_on(bin, &contract, CRATE).await
}

async fn record_break(f: &Fixture) {
    let output = format!(
        "error[E0308]: mismatched types\n --> {BROKEN}:28:8\nerror: could not compile `cairn-core` (lib) due to 1 previous error\n"
    );
    let failure = compile_failure(&output, |path| Some(path.into())).unwrap();
    let evidence = serde_json::to_string(&StoredCompileEvidence::Failed {
        fingerprint: Some(failure.fingerprint),
        command: "cargo check --manifest-path src-tauri/Cargo.toml -p cairn-core".into(),
        cargo_packages: BTreeSet::new(),
        targets: failure.targets,
        diagnostics: Vec::new(),
        diagnostics_omitted: 0,
    })
    .unwrap();
    f.local
        .execute(
            "INSERT INTO check_result_observations
               (id,project_id,commit_sha,tree_hash,check_name,input_hash,environment_fingerprint,
                exit_code,verdict,complete,reusable,parser_version,result_schema_version,ran_at,
                duration_ms,cadence,output_tail,verdict_platform,compile_diagnostic_json)
             VALUES('main-break','p',?1,'main-tree',?2,'main-input','env',101,'failed',1,1,1,1,?3,5,
                'main','',?4,?5)",
            cairn_db::turso::params![
                f.main.as_str(),
                SUITE,
                chrono::Utc::now().timestamp_millis(),
                std::env::consts::OS,
                evidence
            ],
        )
        .await
        .unwrap();
}

async fn forget_break(f: &Fixture) {
    // WHY: The retention guard silently keeps an observation whose incident source is unprocessed.
    f.local
        .execute(
            "UPDATE main_incident_sources SET processed_at=1 WHERE observation_id='main-break'",
            (),
        )
        .await
        .unwrap();
    let forgotten = f
        .local
        .execute(
            "DELETE FROM check_result_observations WHERE id='main-break'",
            (),
        )
        .await
        .unwrap();
    assert_eq!(forgotten, 1);
}

struct Machine {
    offers: Arc<AtomicUsize>,
    runs: Arc<AtomicUsize>,
    claims: Arc<AtomicBool>,
}

impl Machine {
    fn attach(f: &Fixture, claims: bool) -> Self {
        let (sender, mut inbox) = tokio::sync::mpsc::unbounded_channel();
        let generation = f.orch.fleet.attach_executor_with_toolchains(sender, CARGO);
        let executor = cairn_config::fleet::COLOCATED_EXECUTOR_ID;
        f.orch.fleet.announce_room_for_test(executor, generation);
        let machine = Self {
            offers: Arc::default(),
            runs: Arc::default(),
            claims: Arc::new(AtomicBool::new(claims)),
        };
        let (offers, runs, claims) = (
            machine.offers.clone(),
            machine.runs.clone(),
            machine.claims.clone(),
        );
        let fleet = f.orch.fleet.clone();
        cairn_common::task::spawn(async move {
            while let Some(message) = inbox.recv().await {
                match message {
                    ExecutorMessage::Offer { entry_id, .. } => {
                        offers.fetch_add(1, Ordering::SeqCst);
                        if claims.load(Ordering::SeqCst) {
                            fleet.handle_executor_message(
                                executor,
                                generation,
                                ExecutorMessage::Claim { entry_id },
                            );
                        }
                    }
                    ExecutorMessage::Granted {
                        request,
                        batch: Some(batch),
                        ..
                    } => {
                        runs.fetch_add(1, Ordering::SeqCst);
                        let outcome = passed_batch(&request, &batch.items[0].header, generation);
                        fleet.handle_executor_message(
                            executor,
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
        machine
    }

    fn offers(&self) -> usize {
        self.offers.load(Ordering::SeqCst)
    }

    fn runs(&self) -> usize {
        self.runs.load(Ordering::SeqCst)
    }
}

async fn hand_off(f: &Fixture) -> String {
    match arm_on_pr_artifact(&f.orch, "j").await.unwrap() {
        Armed::Wave { filed, .. } => {
            let [lane] = filed.as_slice() else {
                panic!("one handoff lane: {filed:?}");
            };
            lane.id.clone()
        }
        other => panic!("the handoff files its lane: {other:?}"),
    }
}

async fn until<F: Future<Output = bool>>(what: &str, mut reached: impl FnMut() -> F) {
    tokio::time::timeout(Duration::from_secs(120), async {
        while !reached().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

async fn until_held(f: &Fixture, id: &str) -> CheckRequestRow {
    until("the lane is held", || async {
        row(&f.orch, id).await.compile_hold.is_some()
    })
    .await;
    row(&f.orch, id).await
}

async fn until_settled(f: &Fixture, id: &str) -> CheckRequestRow {
    for _ in 0..1500 {
        let lane = row(&f.orch, id).await;
        if !lane.is_open() {
            return lane;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    panic!("the lane never settled: {:?}", row(&f.orch, id).await);
}

async fn recheck(f: &Fixture) {
    recheck_compile_holds(&f.orch, Some("p"), None)
        .await
        .unwrap();
}

async fn lane(f: &Fixture) -> NodeCheckStatus {
    cairn_core::execution::checks_status::node_check_statuses_at_head(&f.orch, "j", &f.agent)
        .await
        .expect("the head's lanes read")
        .into_iter()
        .find(|lane| lane.name == SUITE)
        .unwrap()
}

fn scenario<F, Fut>(name: &'static str, body: F)
where
    F: FnOnce(String) -> Fut + Send + 'static,
    Fut: Future<Output = ()> + 'static,
{
    let bin = cairn_core_base::jj::testing::jj_bin().expect("jj is a required test toolchain");
    cairn_core::stack_headroom::within_budget(name, move || body(bin));
}

#[test]
#[serial_test::serial(jj)]
fn a_handoff_lane_on_a_broken_base_waits_and_runs_once_the_break_is_gone() {
    scenario("held handoff lane", |bin| async move {
        let f = broken_base(&bin).await;
        record_break(&f).await;
        let machine = Machine::attach(&f, true);
        let id = hand_off(&f).await;

        let held = until_held(&f, &id).await;
        assert_eq!(held.state, "queued", "{held:?}");
        assert!(requests::standing(&held).starts_with("Held: main does not compile"));
        let status = lane(&f).await;
        assert_eq!(status.state, NodeCheckState::Pending, "{status:?}");
        assert!(status.has_open_request(), "it holds settlement open");
        assert!(status
            .notice
            .as_deref()
            .is_some_and(|notice| notice.contains("Held: main does not compile")));

        requests::forget_driver_for_test(&id);
        f.local
            .execute(
                "UPDATE check_requests SET compile_hold_json=NULL WHERE id=?1",
                (id.as_str(),),
            )
            .await
            .unwrap();
        requests::rearm(&f.orch, &f.local, row(&f.orch, &id).await).await;
        until_held(&f, &id).await;

        f.local
            .execute("UPDATE projects SET default_branch='gone' WHERE id='p'", ())
            .await
            .unwrap();
        recheck(&f).await;
        tokio::time::sleep(Duration::from_millis(500)).await;
        assert!(
            row(&f.orch, &id).await.compile_hold.is_some(),
            "unreadable evidence is not a repair"
        );
        assert_eq!(machine.offers(), 0, "nothing reached the fleet while held");

        f.local
            .execute("UPDATE projects SET default_branch='main' WHERE id='p'", ())
            .await
            .unwrap();
        forget_break(&f).await;
        recheck(&f).await;
        let settled = until_settled(&f, &id).await;
        assert_eq!(settled.state, "recorded", "{settled:?}");
        assert_eq!(settled.compile_hold, None);
        assert_eq!(machine.runs(), 1);
    });
}

struct HiddenTree(Vec<(std::path::PathBuf, std::path::PathBuf)>);

impl HiddenTree {
    fn of(f: &Fixture, commit: &str) -> Self {
        let tree = cairn_core_base::jj::tests::git_stdout(
            &f.repo,
            &["rev-parse", &format!("{commit}^{{tree}}")],
        );
        let (prefix, rest) = tree.trim().split_at(2);
        let store = cairn_core_base::jj::project_store_dir(&f.orch.config_dir, &f.repo);
        let hidden: Vec<_> = [
            Some(f.repo.join(".git")),
            cairn_core_base::jj::store_git_dir(&store),
        ]
        .into_iter()
        .flatten()
        .filter_map(|git_dir| {
            let object = git_dir.join("objects").join(prefix).join(rest);
            let aside = object.with_extension("hidden");
            std::fs::rename(&object, &aside)
                .ok()
                .map(|()| (aside, object))
        })
        .collect();
        assert!(!hidden.is_empty(), "the tree of {commit} is a loose object");
        let read = std::process::Command::new("git")
            .args(["ls-tree", commit])
            .current_dir(&f.repo)
            .output()
            .unwrap();
        assert!(!read.status.success(), "the tree of {commit} is unreadable");
        Self(hidden)
    }

    fn restore(self) {
        for (aside, object) in self.0 {
            std::fs::rename(aside, object).unwrap();
        }
    }
}

async fn assert_stays_held(f: &Fixture, id: &str, machine: &Machine, why: &str) {
    recheck(f).await;
    for _ in 0..100 {
        assert!(row(&f.orch, id).await.compile_hold.is_some(), "{why}");
        assert_eq!(machine.offers(), 0, "{why}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

#[test]
#[serial_test::serial(jj)]
fn an_unreadable_witness_never_releases_a_held_lane() {
    scenario("unreadable witness", |bin| async move {
        let f = broken_base(&bin).await;
        record_break(&f).await;
        let machine = Machine::attach(&f, true);
        let id = hand_off(&f).await;
        until_held(&f, &id).await;

        let hidden = HiddenTree::of(&f, &f.main);
        assert_stays_held(&f, &id, &machine, "the break's own tree is unreadable").await;
        hidden.restore();

        let repair = commit(&f.repo, &[(BROKEN, "// repaired source")], "repair main");
        f.import();
        let hidden = HiddenTree::of(&f, &repair);
        assert_stays_held(&f, &id, &machine, "main's tip cannot be compared").await;
        hidden.restore();

        recheck(&f).await;
        let settled = until_settled(&f, &id).await;
        assert_eq!(settled.state, "recorded", "{settled:?}");
    });
}

#[test]
#[serial_test::serial(jj)]
fn a_lane_already_queued_is_pulled_back_when_main_records_the_break() {
    scenario("queued handoff lane", |bin| async move {
        let f = broken_base(&bin).await;
        let machine = Machine::attach(&f, false);
        let id = hand_off(&f).await;
        until("the lane is queued in the fleet", || async {
            !f.orch.fleet.queued_checks("requested", None).is_empty()
        })
        .await;

        record_break(&f).await;
        f.orch.reconcile_parked_lanes("p").await;
        let held = until_held(&f, &id).await;
        assert_eq!(held.state, "queued");
        assert_eq!(
            held.request_id, None,
            "recovery must not read the withdrawn lane as this request's ending"
        );
        assert!(f.orch.fleet.queued_checks("requested", None).is_empty());

        machine.claims.store(true, Ordering::SeqCst);
        forget_break(&f).await;
        recheck(&f).await;
        let settled = until_settled(&f, &id).await;
        assert_eq!(settled.state, "recorded", "{settled:?}");
        assert_eq!(machine.runs(), 1);
    });
}

#[test]
#[serial_test::serial(jj)]
fn a_repair_on_main_carries_the_branch_and_a_refused_carry_still_runs_the_lane() {
    scenario("repaired main", |bin| async move {
        for conflicts in [false, true] {
            let f = broken_base(&bin).await;
            record_break(&f).await;
            let machine = Machine::attach(&f, true);
            let id = hand_off(&f).await;
            until_held(&f, &id).await;
            assert_eq!(machine.offers(), 0);

            let mut repair = vec![(BROKEN, "// repaired source")];
            if conflicts {
                repair.push(("b/y", "main's own"));
            }
            commit(&f.repo, &repair, "repair main");
            f.import();
            recheck(&f).await;

            let settled = until_settled(&f, &id).await;
            assert_eq!(
                settled.state, "recorded",
                "conflicts={conflicts}: {settled:?}"
            );
            assert_eq!(settled.commit_sha.as_deref(), Some(f.agent.as_str()));
            let head = cairn_core::execution::cache::resolve_job_logical_head(&f.orch, "j")
                .await
                .unwrap();
            assert_eq!(
                head != f.agent,
                !conflicts,
                "conflicts={conflicts}: the branch is carried onto the repair when it can be"
            );
        }
    });
}

#[test]
#[serial_test::serial(jj)]
fn a_held_lane_can_be_cancelled_or_superseded_and_an_explicit_request_still_runs() {
    scenario("held lane endings", |bin| async move {
        let f = broken_base(&bin).await;
        record_break(&f).await;
        let machine = Machine::attach(&f, true);
        let first = hand_off(&f).await;
        until_held(&f, &first).await;

        let explicit = requests::file_check_request(&f.orch, spec(SUITE, Some(&f.agent)))
            .await
            .unwrap();
        let settled = until_settled(&f, &explicit.id).await;
        assert_eq!(settled.state, "recorded", "{settled:?}");
        assert_eq!(machine.runs(), 1);
        assert!(row(&f.orch, &first).await.is_open());

        git(&f.repo, &["checkout", "-q", AGENT_BRANCH]);
        commit(&f.repo, &[("b/y", "3")], "more agent work");
        git(&f.repo, &["checkout", "-q", "main"]);
        f.import();
        let second = hand_off(&f).await;
        assert_eq!(row(&f.orch, &first).await.state, "cancelled");
        until("the superseded lane's driver ends", || async {
            !requests::driving_for_test(&first)
        })
        .await;

        let held = until_held(&f, &second).await;
        requests::cancel_check_request(
            &f.orch,
            &f.local,
            &held,
            "the test",
            cairn_fleet::execution_lifetime::CancelCause::Unrecorded,
        )
        .await
        .unwrap();
        assert_eq!(row(&f.orch, &second).await.state, "cancelled");
        until("the cancelled lane's driver ends", || async {
            !requests::driving_for_test(&second)
        })
        .await;
        assert_eq!(machine.runs(), 1, "only the explicit request ran");
    });
}
