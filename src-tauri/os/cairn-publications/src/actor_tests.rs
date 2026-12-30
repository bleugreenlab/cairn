mod actor {
    use crate::testing::{plan, *};
    use crate::{
        desktop, new_publication, now_ms, now_unix_ms, requeue_request, Actor, LegPlacer,
        ProjectContext, SettleWatch, DESKTOP_RELEASE, PUBLISHER_SETTLE, PUBLISH_DID_NOT_SUCCEED,
        PUBLISH_RECORDED_NO_DIGEST,
    };
    use cairn_checks::failure::CheckExecutionFailure;
    use cairn_common::executor_protocol::PublicationCustody;
    use cairn_common::executor_protocol::{
        CellCommandClass, PublishIsolationEvidence, PublishIsolationVerdict,
    };
    use cairn_common::wire_vocabulary::CellPriority;
    use cairn_core::execution::checks::{PlannedCheckBatchOutcome, PlannedCheckRequest};
    use cairn_core::execution::wire::CheckResourceIdentityInput;
    use cairn_core::internal::fleet::KnownMachinePlatform;
    use cairn_core::internal::publication_port::StartRequest;
    use cairn_core::runs::batches::checks::CheckExecResult;
    use cairn_core_base::storage::LocalDb;
    use cairn_db::storage::publications::{self as ledger, LegAsset, LegUpdate, NewPublication};
    use cairn_db::storage::publications::{Publication, PublicationLeg};
    use serde_json::json;
    use serde_json::Value;
    use std::collections::BTreeMap;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::time::Duration;

    const LINUX: &str = "x86_64-unknown-linux-gnu";
    const MAC: &str = "aarch64-apple-darwin";

    #[derive(Debug, Clone)]
    struct Placed {
        name: String,
        checkpoint_name: String,
        command: String,
        custody: Option<PublicationCustody>,
        env: Vec<(String, String)>,
    }

    type Script = Box<dyn Fn(&str) -> (i32, String) + Send + Sync>;

    struct FakePlacer {
        script: Script,
        placed: Mutex<Vec<Placed>>,
        requests: Mutex<Vec<PlannedCheckRequest>>,
        stopped: Mutex<Vec<String>>,
        held: Mutex<BTreeMap<String, String>>,
    }

    impl LegPlacer for FakePlacer {
        fn place(
            &self,
            request: PlannedCheckRequest,
        ) -> futures_util::future::BoxFuture<'_, Result<PlannedCheckBatchOutcome, String>> {
            self.requests.lock().unwrap().push(request.clone());
            let item = &request.item;
            let CheckResourceIdentityInput::Checkpoint { name, .. } = &item.resource_identity
            else {
                panic!("publication placement must use a checkpoint identity");
            };
            self.placed.lock().unwrap().push(Placed {
                name: item.name.clone(),
                checkpoint_name: name.clone(),
                command: item.command.clone(),
                custody: request.publication,
                env: item.env.clone(),
            });
            if self.stopped.lock().unwrap().contains(&item.name) {
                return Box::pin(async move {
                    Ok(PlannedCheckBatchOutcome {
                        results: std::collections::HashMap::from([(
                            0,
                            Err(CheckExecutionFailure::Cancelled(
                                cairn_fleet::execution_lifetime::CancelCause::RunnerStopping,
                            )),
                        )]),
                        request: None,
                        delta: None,
                        store_dir: None,
                    })
                });
            }
            let (exit, output) = (self.script)(&item.name);
            let until = self.held.lock().unwrap().get(&item.name).cloned();
            Box::pin(async move {
                while let Some(until) = &until {
                    if self
                        .placed
                        .lock()
                        .unwrap()
                        .iter()
                        .any(|leg| leg.name == *until)
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(1)).await;
                }
                Ok(PlannedCheckBatchOutcome {
                    results: std::collections::HashMap::from([(
                        0,
                        Ok(CheckExecResult {
                            exit_code: Some(exit),
                            output,
                            timed_out: false,
                            duration_ms: None,
                            provenance: None,
                            publication: None,
                            unapplied_changes: Vec::new(),
                        }),
                    )]),
                    request: None,
                    delta: None,
                    store_dir: None,
                })
            })
        }
    }

    fn machine(
        name: &str,
        os: &str,
        role: cairn_core::internal::fleet::MachineRole,
    ) -> KnownMachinePlatform {
        KnownMachinePlatform {
            executor_id: name.into(),
            name: name.into(),
            os: os.into(),
            arch: if os == "macos" { "aarch64" } else { "x86_64" }.into(),
            toolchains: Some(vec!["rust".into(), "bun".into()]),
            role,
            publish_isolation: (role == cairn_core::internal::fleet::MachineRole::PublishOnly)
                .then(|| PublishIsolationEvidence {
                    verdict: PublishIsolationVerdict::Pass,
                    measured_at_unix_ms: now_unix_ms(),
                    windows_owner_gap: None,
                    lines: Vec::new(),
                }),
            effective_isolation: None,
            publish_kinds: cairn_common::executor_protocol::PublicationKind::PUBLISHER_DEFAULT
                .to_vec(),
        }
    }

    fn result(document: Value) -> String {
        format!("{}{document}\n", plan::LEG_RESULT_MARKER)
    }

    const COMBINED_SHA: &str = "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";

    const MANIFEST_SHA: &str = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";

    fn combined_output() -> String {
        result(json!({"leg": "combine", "target": "all", "assets": [
            {"name": "executor-manifest-v171.json", "sha256": COMBINED_SHA, "size": 9}
        ]}))
    }

    fn asset() -> Value {
        json!([{"name": "cairn-exec-v171-x", "sha256": "a".repeat(64), "size": 3}])
    }

    fn plan_output(targets: &[(&str, bool)], combined_live: bool) -> String {
        let plans: Vec<Value> = targets
                .iter()
                .map(|(target, publish)| {
                    json!({"target": target, "publish": publish, "deferred": false, "reason": "changed"})
                })
                .collect();
        format!(
            "{}{}\n",
            plan::PLAN_RESULT_MARKER,
            json!({"protocolVersion": 171, "plans": plans, "combinedLive": combined_live})
        )
    }

    fn publisher_output(publish_ok: bool) -> (i32, String) {
        let mut out = result(json!({"leg": "build", "target": LINUX, "assets": asset()}));
        out.push_str(&result(json!({"leg": "manifest", "target": LINUX, "verifier": {"check": "manifest-shape", "result": "pass"}})));
        if publish_ok {
            out.push_str(&result(json!({"leg": "publish", "target": LINUX, "assets": asset(), "manifestSha256": MANIFEST_SHA, "artifactLocation": "https://github.com/bleugreenlab/cairn/releases/tag/executor-protocol-v171"})));
            (0, out)
        } else {
            out.push_str(&result(
                json!({"leg": "publish", "target": LINUX, "error": "upload refused: 403"}),
            ));
            (1, out)
        }
    }

    struct Harness {
        _dir: tempfile::TempDir,
        db: Arc<LocalDb>,
        actor: Actor,
        placer: Arc<FakePlacer>,
        context: ProjectContext,
        settle: FakeSettle,
    }

    type Step = Box<dyn FnOnce(&mut Vec<KnownMachinePlatform>, u64) + Send>;

    #[derive(Clone)]
    struct FakeSettle {
        fleet: Fleet,
        clock: Arc<AtomicU64>,
        monotonic_ms: Arc<AtomicU64>,
        steps: Arc<Mutex<std::collections::VecDeque<Step>>>,
        asked: Arc<Mutex<Vec<Duration>>>,
        forbidden: Arc<AtomicBool>,
    }

    impl FakeSettle {
        fn then(&self, step: impl FnOnce(&mut Vec<KnownMachinePlatform>, u64) + Send + 'static) {
            self.steps.lock().unwrap().push_back(Box::new(step));
        }

        fn asked(&self) -> Vec<Duration> {
            self.asked.lock().unwrap().clone()
        }

        fn forbid(&self) {
            self.forbidden.store(true, Ordering::SeqCst);
        }
    }

    impl SettleWatch for FakeSettle {
        fn next(&mut self, within: Duration) -> futures_util::future::BoxFuture<'_, ()> {
            assert!(
                !self.forbidden.load(Ordering::SeqCst),
                "a leg waited for a publisher ({within:?})"
            );
            self.asked.lock().unwrap().push(within);
            let step = self.steps.lock().unwrap().pop_front();
            match step {
                Some(step) => {
                    self.monotonic_ms.fetch_add(5_000, Ordering::SeqCst);
                    let now = self.clock.fetch_add(5_000, Ordering::SeqCst) + 5_000;
                    step(&mut self.fleet.lock().unwrap(), now);
                }
                None => {
                    let within = within.as_millis() as u64;
                    self.monotonic_ms.fetch_add(within, Ordering::SeqCst);
                    self.clock.fetch_add(within, Ordering::SeqCst);
                }
            }
            Box::pin(async {})
        }
    }

    fn unattached(mut machine: KnownMachinePlatform) -> KnownMachinePlatform {
        machine.toolchains = None;
        machine.publish_isolation = None;
        machine
    }

    fn attach(
        machines: &mut [KnownMachinePlatform],
        name: &str,
        verdict: PublishIsolationVerdict,
        at: u64,
    ) {
        let machine = machines
            .iter_mut()
            .find(|machine| machine.name == name)
            .unwrap_or_else(|| panic!("no {name} in the fleet"));
        machine.toolchains = Some(vec!["rust".into(), "bun".into()]);
        machine.publish_isolation = Some(PublishIsolationEvidence {
            verdict,
            measured_at_unix_ms: at,
            windows_owner_gap: None,
            lines: Vec::new(),
        });
    }

    type Fleet = Arc<Mutex<Vec<KnownMachinePlatform>>>;

    async fn harness(machines: Vec<KnownMachinePlatform>, script: Script) -> Harness {
        harness_with(
            Arc::new(Mutex::new(machines)),
            Arc::new(AtomicU64::new(now_unix_ms())),
            script,
        )
        .await
    }

    async fn harness_with(fleet: Fleet, clock: Arc<AtomicU64>, script: Script) -> Harness {
        let dir = tempfile::tempdir().unwrap();
        let db = Arc::new(
            LocalDb::open_migrated_for_test(dir.path().join("ledger.db"))
                .await
                .unwrap(),
        );
        let placer = Arc::new(FakePlacer {
            script,
            placed: Mutex::new(Vec::new()),
            requests: Mutex::new(Vec::new()),
            stopped: Mutex::new(Vec::new()),
            held: Mutex::default(),
        });
        let settle = FakeSettle {
            fleet: fleet.clone(),
            clock: clock.clone(),
            monotonic_ms: Arc::default(),
            steps: Arc::default(),
            asked: Arc::default(),
            forbidden: Arc::default(),
        };
        let watch = settle.clone();
        let monotonic = settle.monotonic_ms.clone();
        let actor = actor(
            db.clone(),
            dir.path().to_path_buf(),
            placer.clone(),
            Arc::new(move || fleet.lock().unwrap().clone()),
            Arc::new(move || clock.load(Ordering::SeqCst)),
            Arc::new(move || Duration::from_millis(monotonic.load(Ordering::SeqCst))),
            Arc::new(move || Box::new(watch.clone()) as Box<dyn SettleWatch>),
        );
        let context = context(dir.path());
        Harness {
            _dir: dir,
            db,
            actor,
            placer,
            context,
            settle,
        }
    }

    impl Harness {
        async fn run(&self, trigger: &str, live_targets: &[&str]) -> (String, Vec<PublicationLeg>) {
            let publication = self.claim(trigger, live_targets, &[]).await;
            let summary = run_executor(&self.actor, &self.context, &publication, &"c".repeat(40))
                .await
                .unwrap();
            (summary, ledger::legs(&self.db, "pub-1").await.unwrap())
        }

        async fn claim(&self, trigger: &str, live_targets: &[&str], force: &[&str]) -> Publication {
            ledger::start(
                &self.db,
                NewPublication {
                    id: "pub-1".into(),
                    project_id: "p".into(),
                    kind: "executor".into(),
                    commit: Some("c".repeat(40)),
                    trigger: trigger.into(),
                    requested_by: None,
                    force_targets: force.iter().map(|t| t.to_string()).collect(),
                    tool: None,
                    mode: if live_targets.is_empty() {
                        "shadow"
                    } else {
                        "live"
                    }
                    .into(),
                    live_targets: live_targets.iter().map(|t| t.to_string()).collect(),
                    created_at: 1,
                    act_id: None,
                    version: None,
                    start_key: None,
                    channel: "stable".into(),
                },
                "",
            )
            .await
            .unwrap();
            ledger::claim_next(&self.db, "p", "executor")
                .await
                .unwrap()
                .unwrap()
        }

        fn placed(&self) -> Vec<Placed> {
            self.placer.placed.lock().unwrap().clone()
        }

        fn requests(&self) -> Vec<PlannedCheckRequest> {
            self.placer.requests.lock().unwrap().clone()
        }

        fn interactive_legs(&self) -> Vec<String> {
            self.requests()
                .into_iter()
                .filter(|request| request.priority != CellPriority::ReviewCheck)
                .map(|request| {
                    assert_eq!(request.priority, CellPriority::AgentInteractive);
                    request.item.name
                })
                .collect()
        }
    }

    fn row<'a>(legs: &'a [PublicationLeg], target: &str, leg: &str) -> &'a PublicationLeg {
        legs.iter()
            .find(|row| row.target == target && row.leg == leg)
            .unwrap_or_else(|| panic!("no {target} {leg} row in {legs:#?}"))
    }

    fn states(legs: &[PublicationLeg]) -> Vec<(String, String, String, String)> {
        legs.iter()
            .map(|row| {
                (
                    row.target.clone(),
                    row.leg.clone(),
                    row.mode.clone(),
                    row.state.clone(),
                )
            })
            .collect()
    }

    fn fleet() -> Vec<KnownMachinePlatform> {
        use cairn_core::internal::fleet::MachineRole;
        vec![
            machine("fedora", "linux", MachineRole::General),
            machine("cairn-publish", "linux", MachineRole::PublishOnly),
            machine("mac", "macos", MachineRole::General),
        ]
    }

    fn measure(fleet: &Fleet, name: &str, verdict: PublishIsolationVerdict, at: u64) {
        let mut machines = fleet.lock().unwrap();
        let machine = machines
            .iter_mut()
            .find(|machine| machine.name == name)
            .unwrap_or_else(|| panic!("no {name} in the fleet"));
        machine.publish_isolation = Some(PublishIsolationEvidence {
            verdict,
            measured_at_unix_ms: at,
            windows_owner_gap: None,
            lines: Vec::new(),
        });
    }

    const MINUTE_MS: u64 = 60_000;

    #[tokio::test]
    async fn combine_reads_the_fleet_when_it_is_laid_out() {
        let fleet: Fleet = Arc::new(Mutex::new(fleet()));
        let changes = fleet.clone();
        let h = harness_with(
            fleet,
            Arc::new(AtomicU64::new(now_unix_ms())),
            Box::new(move |name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                "publish x86_64-unknown-linux-gnu build" => {
                    measure(
                        &changes,
                        "cairn-publish",
                        PublishIsolationVerdict::Fail {
                            reason: "the runner's credentials are readable".into(),
                        },
                        now_unix_ms(),
                    );
                    publisher_output(true)
                }
                "publish x86_64-unknown-linux-gnu verify" => (0, result(json!({"leg": "verify"}))),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        let (_, legs) = h.run("manual", &[LINUX]).await;
        for leg in ["build", "publish", "verify"] {
            assert_eq!(row(&legs, LINUX, leg).state, "succeeded", "{leg}");
        }
        let combine = row(&legs, "all", "combine");
        assert_eq!(combine.state, "deferred");
        let reason = combine.reason.as_deref().unwrap();
        assert!(
            reason.contains("cairn-publish") && reason.contains("isolation FAIL"),
            "{reason}"
        );
        assert_eq!(row(&legs, "all", "verify").state, "deferred");
        assert!(h
            .placed()
            .iter()
            .all(|placed| !placed.name.starts_with("publish all ")
                || placed.name == "publish all plan"));
    }

    #[tokio::test]
    async fn a_target_the_plan_deferred_keeps_the_plans_reason_when_a_builder_appears() {
        use cairn_core::internal::fleet::MachineRole;
        let plan_reason =
            "deferred: no eligible builder for x86_64-unknown-linux-gnu: placement found none";
        let fleet: Fleet = Arc::new(Mutex::new(vec![
            machine("fedora", "linux", MachineRole::General),
            machine("mac", "macos", MachineRole::General),
        ]));
        let changes = fleet.clone();
        let h = harness_with(
                fleet,
                Arc::new(AtomicU64::new(now_unix_ms())),
                Box::new(move |name: &str| match name {
                    "publish all plan" => {
                        changes.lock().unwrap().push(machine(
                            "cairn-publish",
                            "linux",
                            MachineRole::PublishOnly,
                        ));
                        (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"protocolVersion": 171, "combinedLive": true, "plans": [
                                    {"target": LINUX, "publish": false, "deferred": true, "reason": plan_reason}
                                ]})
                            ),
                        )
                    }
                    other => panic!("{other} must not be placed"),
                }),
            )
            .await;
        let (_, legs) = h.run("manual", &[LINUX]).await;
        for leg in ["build", "publish"] {
            let row = row(&legs, LINUX, leg);
            assert_eq!(
                (row.state.as_str(), row.reason.as_deref()),
                ("deferred", Some(plan_reason)),
                "{leg}"
            );
        }
        assert_eq!(row(&legs, LINUX, "verify").state, "deferred");
        let placed = h.placed();
        assert_eq!(placed.len(), 1, "only the plan was placed");
        let eligible = placed[0]
            .command
            .split("--eligible-targets=")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap();
        assert!(
            !eligible.split(',').any(|target| target == LINUX),
            "{eligible}"
        );
    }

    #[tokio::test]
    async fn a_live_targets_publisher_that_attaches_after_claim_is_offered_to_the_plan() {
        use cairn_core::internal::fleet::MachineRole;
        let fleet: Fleet = Arc::new(Mutex::new(vec![
            machine("fedora", "linux", MachineRole::General),
            unattached(machine("cairn-publish", "linux", MachineRole::PublishOnly)),
            machine("mac", "macos", MachineRole::General),
        ]));
        let h = harness_with(
            fleet,
            Arc::new(AtomicU64::new(now_unix_ms())),
            Box::new(|name: &str| match name {
                "publish all plan" => (
                    0,
                    format!(
                        "{}{}\n",
                        plan::PLAN_RESULT_MARKER,
                        json!({"protocolVersion": 171, "combinedLive": true, "plans": []})
                    ),
                ),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        h.settle.then(|machines, now| {
            attach(
                machines,
                "cairn-publish",
                PublishIsolationVerdict::Pass,
                now,
            )
        });
        h.run("manual", &[LINUX]).await;
        let placed = h.placed();
        let eligible = placed[0]
            .command
            .split("--eligible-targets=")
            .nth(1)
            .and_then(|rest| rest.split_whitespace().next())
            .unwrap();
        assert!(
            eligible.split(',').any(|target| target == LINUX),
            "{eligible}"
        );
        assert_eq!(h.settle.asked().len(), 1);
    }

    #[tokio::test]
    async fn a_live_target_publishes_then_verifies_then_combines_in_order() {
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true), (MAC, true)], true)),
                "publish x86_64-unknown-linux-gnu build" => publisher_output(true),
                "publish aarch64-apple-darwin build" => (
                    0,
                    result(json!({"leg": "manifest", "target": MAC, "assets": asset()})),
                ),
                "publish all combine" => (0, combined_output()),
                _ => (0, result(json!({"leg": "verify"}))),
            }),
        )
        .await;
        let (_, legs) = h.run("manual", &[LINUX]).await;
        let mut got = states(&legs);
        got.sort();
        let ok = |target: &str, leg: &str, mode: &str| {
            (target.into(), leg.into(), mode.into(), "succeeded".into())
        };
        let mut expected = vec![
            ok("all", "plan", "shadow"),
            ok(LINUX, "build", "live"),
            ok(LINUX, "publish", "live"),
            ok(LINUX, "verify", "live"),
            ok(MAC, "build", "shadow"),
            ok(MAC, "verify", "shadow"),
            ok("all", "combine", "live"),
            ok("all", "verify", "live"),
        ];
        expected.sort();
        assert_eq!(got, expected);
        let publish = row(&legs, LINUX, "publish");
        assert_eq!(
            publish.artifact_location.as_deref(),
            Some("https://github.com/bleugreenlab/cairn/releases/tag/executor-protocol-v171")
        );
        assert_eq!(publish.assets.len(), 1);
        assert_eq!(row(&legs, LINUX, "build").assets.len(), 1);
        assert!(row(&legs, MAC, "build").artifact_location.is_none());
        let placed = h.placed();
        let order: Vec<&str> = placed
            .iter()
            .map(|placed| placed.name.as_str())
            .filter(|name| !name.contains(MAC))
            .collect();
        assert_eq!(
            order,
            [
                "publish all plan",
                "publish x86_64-unknown-linux-gnu build",
                "publish x86_64-unknown-linux-gnu verify",
                "publish all combine",
                "publish all verify",
            ]
        );
        let custody = |name: &str| {
            placed
                .iter()
                .find(|placed| placed.name == name)
                .unwrap()
                .custody
                .map(|custody| custody.publisher_required)
        };
        assert_eq!(
            custody("publish x86_64-unknown-linux-gnu build"),
            Some(true)
        );
        assert_eq!(custody("publish all combine"), Some(true));
        assert_eq!(custody("publish aarch64-apple-darwin build"), Some(false));
        assert_eq!(
            custody("publish x86_64-unknown-linux-gnu verify"),
            Some(false)
        );
        let live_build = placed
            .iter()
            .find(|placed| placed.name == "publish x86_64-unknown-linux-gnu build")
            .unwrap();
        assert_eq!(
            CellCommandClass::classify(&live_build.command),
            CellCommandClass::ReleaseBuild
        );
        assert!(live_build.command.contains("publish-leg.ts publish"));
        assert!(h.interactive_legs().is_empty());
        assert_eq!(
            live_build.checkpoint_name,
            "publish executor x86_64-unknown-linux-gnu build"
        );
        let command = |name: &str| {
            &placed
                .iter()
                .find(|placed| placed.name == name)
                .unwrap()
                .command
        };
        let target_verify = command("publish x86_64-unknown-linux-gnu verify");
        assert!(
            target_verify.ends_with(&format!("--after-publish --expect-sha256 {MANIFEST_SHA}")),
            "the target's verify waits for the manifest its publish uploaded: {target_verify}"
        );
        let shadow_verify = command("publish aarch64-apple-darwin verify");
        assert!(
            !shadow_verify.contains("--after-publish")
                && !shadow_verify.contains("--expect-sha256"),
            "{shadow_verify}"
        );
        let combined_verify = placed
            .iter()
            .find(|placed| placed.name == "publish all verify")
            .unwrap();
        assert!(
            combined_verify
                .command
                .ends_with(&format!("--after-publish --expect-sha256 {}", COMBINED_SHA)),
            "the combined verify waits for the bytes its combine uploaded: {}",
            combined_verify.command
        );
    }

    #[tokio::test]
    async fn tool_pin_verify_uses_its_own_placement_suite() {
        let h = harness(
            fleet(),
            Box::new(|name| {
                assert_eq!(name, "publish codex verify");
                (0, result(json!({"leg": "verify", "target": "codex"})))
            }),
        )
        .await;
        let commit = "c".repeat(40);
        let request = StartRequest {
            kind: Some("toolPin".into()),
            tool: Some("codex".into()),
            trigger: "manual".into(),
            ..Default::default()
        };
        let queued = new_publication("p", &request, commit.clone(), Vec::new());
        ledger::start(&h.db, queued, "").await.unwrap();
        let publication = ledger::claim_next(&h.db, "p", "toolPin")
            .await
            .unwrap()
            .unwrap();

        run_tool_pin(&h.actor, &h.context, &publication, &commit)
            .await
            .unwrap();

        let placed = h.placed();
        assert_eq!(placed.len(), 1);
        assert_eq!(placed[0].checkpoint_name, "publish toolPin codex verify");
        assert!(h.interactive_legs().is_empty());
    }

    #[tokio::test]
    async fn a_merge_publishes_both_linux_targets_in_publisher_batches() {
        const ARM: &str = "aarch64-unknown-linux-gnu";
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (
                    0,
                    plan_output(&[(LINUX, true), (ARM, true), (MAC, true)], true),
                ),
                "publish x86_64-unknown-linux-gnu build" => publisher_output(true),
                "publish aarch64-unknown-linux-gnu build" => {
                    let (exit, output) = publisher_output(true);
                    (exit, output.replace(LINUX, ARM))
                }
                "publish all combine" => (0, combined_output()),
                _ => (0, result(json!({"leg": "verify"}))),
            }),
        )
        .await;
        let (_, legs) = h.run("merge", &[LINUX, ARM]).await;
        assert!(legs.iter().all(|row| row.target != MAC));
        let placed = h.placed();
        for target in [LINUX, ARM] {
            for leg in ["build", "publish", "verify"] {
                assert_eq!(row(&legs, target, leg).state, "succeeded");
            }
            let batch = placed
                .iter()
                .find(|batch| batch.name == format!("publish {target} build"))
                .unwrap();
            assert_eq!(batch.custody, Some(plan::custody_for(true)));
            assert!(batch
                .command
                .contains(&format!("publish-leg.ts publish --target {target}")));
            let eligible =
                eligible_builders(&h.actor, "pub-1", target, batch.custody.unwrap()).await;
            assert_eq!(eligible, ["cairn-publish"]);
            assert_eq!(row(&legs, target, "publish").assets.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_runner_stop_leaves_its_publication_for_boot_to_requeue() {
        const ARM: &str = "aarch64-unknown-linux-gnu";
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        h.placer
            .stopped
            .lock()
            .unwrap()
            .push("publish all plan".into());
        let publication = h.claim("manual", &[LINUX], &[LINUX, ARM]).await;
        let summary = run_executor(&h.actor, &h.context, &publication, &"c".repeat(40))
            .await
            .unwrap();
        assert_eq!(summary, "plan failed: cancelled: RunnerStopping");
        finish(&h.actor, &publication, &summary).await.unwrap();
        let interrupted = ledger::interrupted(&h.db).await.unwrap();
        assert_eq!(interrupted.len(), 1, "left running for boot");
        let request = requeue_request(&interrupted[0]);
        assert_eq!(
            (request.kind.as_deref(), request.commit.as_deref()),
            (Some("executor"), None),
            "re-queued at the default branch's tip"
        );
        let mut again = new_publication("p", &request, "d".repeat(40), vec![LINUX.into()]);
        again.id = "pub-2".into();
        let requeued = ledger::requeue_interrupted(&h.db, "pub-1", again, now_ms())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(requeued.publication.force_targets, [LINUX, ARM]);
        assert_eq!(requeued.publication.trigger, "manual");
        let cut = ledger::get(&h.db, "pub-1").await.unwrap().unwrap();
        assert_eq!(
            cut.summary.as_deref(),
            Some("runner restarted mid-leg; re-queued as pub-2")
        );

        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, false)], true)),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        let publication = h.claim("manual", &[LINUX], &[LINUX]).await;
        let summary = run_executor(&h.actor, &h.context, &publication, &"c".repeat(40))
            .await
            .unwrap();
        finish(&h.actor, &publication, &summary).await.unwrap();
        assert!(ledger::interrupted(&h.db).await.unwrap().is_empty());
        let row = ledger::get(&h.db, "pub-1").await.unwrap().unwrap();
        assert_eq!(row.state, "settled", "{summary}");
    }

    #[tokio::test]
    async fn a_publish_without_a_manifest_digest_defers_its_verify() {
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                "publish x86_64-unknown-linux-gnu build" => {
                    let (exit, output) = publisher_output(true);
                    (exit, output.replace(MANIFEST_SHA, ""))
                }
                "publish all combine" => (0, combined_output()),
                "publish all verify" => (0, result(json!({"leg": "verify"}))),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        let (_, legs) = h.run("manual", &[LINUX]).await;
        assert_eq!(row(&legs, LINUX, "publish").state, "succeeded");
        let verify = row(&legs, LINUX, "verify");
        assert_eq!(
            (verify.state.as_str(), verify.reason.as_deref()),
            ("deferred", Some(PUBLISH_RECORDED_NO_DIGEST))
        );
    }

    #[tokio::test]
    async fn a_failed_publish_defers_its_verify() {
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true)], true)),
                _ => publisher_output(false),
            }),
        )
        .await;
        let (_, legs) = h.run("manual", &[LINUX]).await;
        assert_eq!(row(&legs, LINUX, "build").state, "succeeded");
        let publish = row(&legs, LINUX, "publish");
        assert_eq!(publish.state, "failed");
        assert!(publish
            .reason
            .as_deref()
            .unwrap()
            .contains("upload refused: 403"));
        assert!(publish.artifact_location.is_none());
        let verify = row(&legs, LINUX, "verify");
        assert_eq!(
            (verify.state.as_str(), verify.reason.as_deref()),
            ("deferred", Some(PUBLISH_DID_NOT_SUCCEED))
        );
        assert!(legs.iter().all(|row| row.leg != "combine"));
        assert_eq!(h.placed().len(), 2, "plan and the publisher batch only");
    }

    #[tokio::test]
    async fn without_a_publisher_live_rows_defer_with_nothing_queued() {
        use cairn_core::internal::fleet::MachineRole;
        const ARM: &str = "aarch64-unknown-linux-gnu";
        let h = harness(
            vec![
                machine("fedora", "linux", MachineRole::General),
                machine("mac", "macos", MachineRole::General),
            ],
            Box::new(|name: &str| match name {
                "publish all plan" => (
                    0,
                    plan_output(&[(LINUX, true), (ARM, true), (MAC, true)], false),
                ),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        let (_, legs) = h.run("merge", &[LINUX, ARM]).await;
        assert!(
            legs.iter().all(|row| row.target != MAC),
            "a merge lays out no shadow rows"
        );
        assert!(legs.iter().all(PublicationLeg::is_terminal), "{legs:#?}");
        for target in [LINUX, ARM] {
            for leg in ["build", "publish"] {
                let row = row(&legs, target, leg);
                assert_eq!(row.state, "deferred", "{target} {leg}");
                row.reason.as_deref().unwrap();
            }
            assert_eq!(row(&legs, target, "verify").state, "deferred");
        }
        assert_eq!(row(&legs, "all", "combine").state, "deferred");
        assert_eq!(row(&legs, "all", "verify").state, "deferred");
        assert_eq!(h.placed().len(), 1, "only the plan was placed");
    }

    #[tokio::test]
    async fn a_stale_combined_manifest_is_combined_with_no_target_to_publish() {
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, false)], false)),
                "publish all combine" => (0, combined_output()),
                _ => (0, result(json!({"leg": "verify"}))),
            }),
        )
        .await;
        let (_, legs) = h.run("heartbeat", &[LINUX]).await;
        let mut got = states(&legs);
        got.sort();
        assert_eq!(
            got.iter()
                .map(|(t, l, _, s)| format!("{t} {l} {s}"))
                .collect::<Vec<_>>(),
            [
                "all combine succeeded",
                "all plan succeeded",
                "all verify succeeded"
            ]
        );
    }

    #[tokio::test]
    async fn a_heartbeat_records_a_deferred_combine_with_no_target_to_publish() {
        let reason = "publication in flight: per-target manifests disagree";
        let h = harness(
            fleet(),
            Box::new(move |name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, false)], false)),
                "publish all combine" => (
                    plan::EXIT_DEFERRED,
                    result(json!({"leg": "combine", "target": "all", "deferred": reason})),
                ),
                other => panic!("{other} must not be placed"),
            }),
        )
        .await;
        let (_, legs) = h.run("heartbeat", &[LINUX]).await;
        assert_eq!(legs.len(), 3, "{legs:#?}");
        assert_eq!(row(&legs, "all", "plan").state, "succeeded");
        let combine = row(&legs, "all", "combine");
        assert_eq!(combine.state, "deferred");
        assert_eq!(combine.reason.as_deref(), Some(reason));
        let verify = row(&legs, "all", "verify");
        assert_eq!(verify.state, "deferred");
        assert_eq!(h.placed().len(), 2, "only plan and combine are placed");
    }

    #[tokio::test]
    async fn with_no_live_targets_the_publication_is_phase_a_shadow() {
        let h = harness(
            fleet(),
            Box::new(|name: &str| match name {
                "publish all plan" => (0, plan_output(&[(LINUX, true)], false)),
                _ => (0, result(json!({"leg": "manifest"}))),
            }),
        )
        .await;
        let (_, legs) = h.run("manual", &[]).await;
        assert!(legs
            .iter()
            .all(|row| row.mode == "shadow" && row.leg != "publish" && row.leg != "combine"));
    }

    mod desktop_release {
        use super::*;
        use cairn_common::executor_protocol::PublicationKind;
        use cairn_core::messages::queued::DeliveryUrgency;
        use cairn_core_base::jj::ReleaseTag;
        use std::sync::atomic::AtomicUsize;

        const WIN: &str = desktop::WINDOWS;

        struct FakeEffects {
            tag: Result<ReleaseTag, String>,
            tags: AtomicUsize,
            notes: Mutex<Vec<(String, DeliveryUrgency)>>,
        }

        impl FakeEffects {
            fn tagging(tag: Result<ReleaseTag, String>) -> Self {
                Self {
                    tag,
                    tags: AtomicUsize::new(0),
                    notes: Mutex::new(Vec::new()),
                }
            }

            fn notes(&self) -> Vec<(String, DeliveryUrgency)> {
                self.notes.lock().unwrap().clone()
            }
        }

        impl desktop::ReleaseEffects for FakeEffects {
            fn tag(
                &self,
                _tag: String,
                _commit: String,
                _for_mirror: bool,
            ) -> futures_util::future::BoxFuture<'_, Result<(ReleaseTag, Vec<u8>), String>>
            {
                self.tags.fetch_add(1, Ordering::SeqCst);
                let tag = self.tag.clone();
                Box::pin(async move {
                    tag.map(|outcome| (outcome, b"annotated tag fixture\n".to_vec()))
                })
            }

            fn notify(
                &self,
                content: String,
                urgency: DeliveryUrgency,
                key: String,
            ) -> futures_util::future::BoxFuture<'_, ()> {
                assert!(key.starts_with("desktop-release:act-1:"), "{key}");
                self.notes.lock().unwrap().push((content, urgency));
                Box::pin(async {})
            }
        }

        fn release_fleet() -> Vec<KnownMachinePlatform> {
            use cairn_core::internal::fleet::MachineRole;
            let publisher = |name: &str, os: &str| {
                let mut machine = machine(name, os, MachineRole::PublishOnly);
                machine.publish_kinds = vec![PublicationKind::DesktopRelease];
                machine
            };
            vec![
                publisher("cairn-release", "linux"),
                publisher("cairn-release-mac", "macos"),
                machine("cairn-publish", "linux", MachineRole::PublishOnly),
            ]
        }

        fn assets(name: &str) -> Value {
            json!([{"name": name, "sha256": "d".repeat(64), "size": 7}])
        }

        fn ok(leg: &str, target: &str, with: Option<Value>) -> String {
            let mut document = json!({"leg": leg, "target": target});
            if let Some(assets) = with {
                document["assets"] = assets;
            }
            result(document)
        }

        fn releasing(probes: Arc<AtomicUsize>) -> Script {
            Box::new(move |name: &str| match name {
                "publish all plan" => (
                    0,
                    format!(
                        "{}{}\n",
                        plan::PLAN_RESULT_MARKER,
                        json!({"version": "1.2.3"})
                    ),
                ),
                "publish aarch64-apple-darwin build" => (
                    0,
                    [
                        ok("build", MAC, None),
                        ok("sign", MAC, None),
                        ok("publish", MAC, Some(assets("cairn_1.2.3_aarch64.dmg"))),
                    ]
                    .concat(),
                ),
                "publish x86_64-unknown-linux-gnu build" => (
                    0,
                    [
                        ok("build", LINUX, None),
                        ok("publish", LINUX, Some(assets("cairn_1.2.3_amd64.deb"))),
                    ]
                    .concat(),
                ),
                "publish x86_64-pc-windows-msvc build" => {
                    if probes.fetch_add(1, Ordering::SeqCst) == 0 {
                        (
                            plan::EXIT_DEFERRED,
                            result(
                                json!({"leg": "build", "target": WIN, "deferred": "waiting for cairn_1.2.3_x64_en-US.msi"}),
                            ),
                        )
                    } else {
                        (
                            0,
                            ok("build", WIN, Some(assets("cairn_1.2.3_x64_en-US.msi"))),
                        )
                    }
                }
                "publish all mirror" => (0, ok("mirror", "all", None)),
                other => match other.split(' ').collect::<Vec<_>>()[..] {
                    ["publish", pass, "combine"] => (
                        0,
                        [
                            ok("combine", pass, Some(assets("latest.json"))),
                            ok("publish", pass, None),
                        ]
                        .concat(),
                    ),
                    ["publish", pass, "verify"] => (0, ok("verify", pass, None)),
                    _ => panic!("unexpected leg {other}"),
                },
            })
        }

        fn measured_at(at: u64) -> (Fleet, Arc<AtomicU64>) {
            let fleet: Fleet = Arc::new(Mutex::new(release_fleet()));
            for publisher in ["cairn-release", "cairn-release-mac"] {
                measure(&fleet, publisher, PublishIsolationVerdict::Pass, at);
            }
            (fleet, Arc::new(AtomicU64::new(at)))
        }

        async fn changing_once_only_windows_is_left(
            fleet: Fleet,
            clock: Arc<AtomicU64>,
            probes: Arc<AtomicUsize>,
            change: impl Fn() + Send + Sync + 'static,
        ) -> Harness {
            let last_leg_before_windows = "macos-linux verify";
            let releasing = releasing(probes);
            let script = Box::new(move |name: &str| {
                if name.strip_prefix("publish ") == Some(last_leg_before_windows) {
                    change();
                }
                releasing(name)
            });
            let h = harness_with(fleet, clock, script).await;
            let first_windows_probe = format!("{WIN} build");
            hold(&h, &format!("{LINUX} build"), &first_windows_probe);
            hold(&h, &first_windows_probe, last_leg_before_windows);
            h
        }

        #[tokio::test]
        async fn a_publisher_that_keeps_measuring_stays_eligible_past_its_first_measurements_horizon(
        ) {
            let t0 = now_unix_ms();
            let (fleet, clock) = measured_at(t0);
            let probes = Arc::new(AtomicUsize::new(0));
            let (changes, ticks) = (fleet.clone(), clock.clone());
            let h = changing_once_only_windows_is_left(fleet, clock, probes.clone(), move || {
                ticks.store(t0 + 100 * MINUTE_MS, Ordering::SeqCst);
                for publisher in ["cairn-release", "cairn-release-mac"] {
                    measure(
                        &changes,
                        publisher,
                        PublishIsolationVerdict::Pass,
                        t0 + 95 * MINUTE_MS,
                    );
                }
            })
            .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(600)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            assert_eq!(row(&legs, WIN, "build").state, "succeeded");
            assert_eq!(probes.load(Ordering::SeqCst), 2);
            let names = names(&h);
            for leg in ["mirror", "combine", "verify"] {
                assert!(
                    names.contains(&format!("publish all {leg}")),
                    "{leg}: {names:?}"
                );
            }
        }

        #[tokio::test]
        async fn a_publisher_that_stops_measuring_mid_release_is_refused_on_the_next_poll() {
            let t0 = now_unix_ms();
            let (fleet, clock) = measured_at(t0);
            let probes = Arc::new(AtomicUsize::new(0));
            let ticks = clock.clone();
            let h = changing_once_only_windows_is_left(fleet, clock, probes.clone(), move || {
                ticks.store(t0 + 91 * MINUTE_MS, Ordering::SeqCst);
            })
            .await;
            assert_refused_on_the_next_poll(&h, &probes, "stale").await;
        }

        #[tokio::test]
        async fn a_publisher_whose_isolation_fails_mid_release_is_refused_on_the_next_poll() {
            let t0 = now_unix_ms();
            let (fleet, clock) = measured_at(t0);
            let probes = Arc::new(AtomicUsize::new(0));
            let changes = fleet.clone();
            let h = changing_once_only_windows_is_left(fleet, clock, probes.clone(), move || {
                measure(
                    &changes,
                    "cairn-release",
                    PublishIsolationVerdict::Fail {
                        reason: "the runner's credentials are readable".into(),
                    },
                    t0,
                );
            })
            .await;
            assert_refused_on_the_next_poll(&h, &probes, "isolation FAIL").await;
        }

        async fn assert_refused_on_the_next_poll(h: &Harness, probes: &AtomicUsize, why: &str) {
            let publication = claim(h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(h, &publication, &effects, Duration::from_secs(600)).await;
            assert!(
                summary.contains("Windows") && summary.contains("did not publish"),
                "{summary}"
            );
            let windows = row(&legs, WIN, "build");
            assert_eq!(windows.state, "deferred");
            let reason = windows.reason.as_deref().unwrap();
            assert!(
                reason.contains("cairn-release") && reason.contains(why),
                "{reason}"
            );
            assert_eq!(probes.load(Ordering::SeqCst), 1);
            assert!(!legs_named(h, "combine").contains(&"all".to_string()));
            assert_eq!(row(&legs, "all", "verify").state, "deferred");
        }

        async fn claim(h: &Harness, id: &str, mode: &str) -> Publication {
            claim_on(h, id, mode, "stable", "1.2.3").await
        }

        async fn claim_on(
            h: &Harness,
            id: &str,
            mode: &str,
            channel: &str,
            version: &str,
        ) -> Publication {
            ledger::start(
                &h.db,
                NewPublication {
                    id: id.into(),
                    project_id: "p".into(),
                    kind: DESKTOP_RELEASE.into(),
                    commit: Some("c".repeat(40)),
                    trigger: "accepted".into(),
                    requested_by: Some("operator".into()),
                    force_targets: Vec::new(),
                    tool: None,
                    mode: mode.into(),
                    live_targets: Vec::new(),
                    created_at: now_ms(),
                    act_id: Some("act-1".into()),
                    version: Some(version.into()),
                    start_key: Some(format!("chain:{id}:1")),
                    channel: channel.into(),
                },
                "",
            )
            .await
            .unwrap();
            ledger::claim_next(&h.db, "p", DESKTOP_RELEASE)
                .await
                .unwrap()
                .unwrap()
        }

        async fn release(
            h: &Harness,
            publication: &Publication,
            effects: &FakeEffects,
            windows_bound: Duration,
        ) -> (String, Vec<PublicationLeg>) {
            let commit = "c".repeat(40);
            let summary = run_release(
                &h.actor,
                &h.context,
                publication,
                &commit,
                effects,
                Duration::ZERO,
                windows_bound,
            )
            .await
            .unwrap();
            (summary, ledger::legs(&h.db, &publication.id).await.unwrap())
        }

        fn hold(h: &Harness, leg: &str, until: &str) {
            h.placer
                .held
                .lock()
                .unwrap()
                .insert(format!("publish {leg}"), format!("publish {until}"));
        }

        fn legs_named(h: &Harness, leg: &str) -> Vec<String> {
            names(h)
                .iter()
                .filter_map(|name| name.strip_prefix("publish ")?.strip_suffix(leg))
                .map(|pass| pass.trim_end().to_string())
                .collect()
        }

        fn queued_notes(effects: &FakeEffects) -> Vec<String> {
            effects
                .notes()
                .into_iter()
                .filter(|(_, urgency)| *urgency == DeliveryUrgency::Queue)
                .map(|(content, _)| content)
                .collect()
        }

        fn names(h: &Harness) -> Vec<String> {
            h.placed().into_iter().map(|placed| placed.name).collect()
        }

        fn booting_fleet(publishers: &[&str]) -> Fleet {
            let machines = release_fleet()
                .into_iter()
                .map(|machine| {
                    if publishers.contains(&machine.name.as_str()) {
                        unattached(machine)
                    } else {
                        machine
                    }
                })
                .collect();
            Arc::new(Mutex::new(machines))
        }

        #[tokio::test]
        async fn a_release_claimed_before_its_publishers_attach_waits_for_them_and_runs() {
            let t0 = now_unix_ms();
            let clock = Arc::new(AtomicU64::new(t0));
            let probes = Arc::new(AtomicUsize::new(0));
            let h = harness_with(
                booting_fleet(&["cairn-release", "cairn-release-mac"]),
                clock.clone(),
                releasing(probes),
            )
            .await;
            h.settle.then(|machines, now| {
                for publisher in ["cairn-release", "cairn-release-mac"] {
                    let pending = PublishIsolationVerdict::Unmeasured {
                        reason: "probe pending".into(),
                    };
                    attach(machines, publisher, pending, now);
                }
            });
            h.settle.then(|machines, now| {
                for publisher in ["cairn-release", "cairn-release-mac"] {
                    attach(machines, publisher, PublishIsolationVerdict::Pass, now);
                }
            });
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            assert!(
                legs.iter().all(|row| row.state == "succeeded"),
                "{:#?}",
                states(&legs)
            );
            assert_eq!(names(&h)[0], "publish all plan");
            assert_eq!(h.settle.asked().len(), 2);
            assert!(clock.load(Ordering::SeqCst) - t0 < PUBLISHER_SETTLE.as_millis() as u64);
        }

        #[tokio::test]
        async fn a_publisher_that_measures_fail_defers_the_plan_without_waiting_out_the_bound() {
            let h = harness_with(
                booting_fleet(&["cairn-release", "cairn-release-mac"]),
                Arc::new(AtomicU64::new(now_unix_ms())),
                releasing(Arc::new(AtomicUsize::new(0))),
            )
            .await;
            h.settle.then(|machines, now| {
                let fail = PublishIsolationVerdict::Fail {
                    reason: "the runner's credentials are readable".into(),
                };
                attach(machines, "cairn-release", fail, now);
                attach(
                    machines,
                    "cairn-release-mac",
                    PublishIsolationVerdict::Pass,
                    now,
                );
            });
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(!summary.contains("succeeded"), "{summary}");
            let plan = row(&legs, "all", "plan");
            assert_eq!(plan.state, "deferred");
            let reason = plan.reason.as_deref().unwrap();
            assert!(
                reason.contains("cairn-release") && reason.contains("isolation FAIL"),
                "{reason}"
            );
            assert!(names(&h).is_empty(), "{:?}", names(&h));
            assert_eq!(h.settle.asked().len(), 1);
        }

        #[tokio::test]
        async fn a_publisher_that_never_attaches_defers_the_plan_at_the_bound() {
            let h = harness_with(
                booting_fleet(&["cairn-release"]),
                Arc::new(AtomicU64::new(now_unix_ms())),
                releasing(Arc::new(AtomicUsize::new(0))),
            )
            .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (_, legs) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
            let plan = row(&legs, "all", "plan");
            assert_eq!(plan.state, "deferred");
            let reason = plan.reason.as_deref().unwrap();
            assert!(
                reason.contains("cairn-release")
                    && reason.contains("isolation unmeasured: executor not started as a publisher"),
                "{reason}"
            );
            assert!(names(&h).is_empty(), "{:?}", names(&h));
            assert_eq!(h.settle.asked(), [PUBLISHER_SETTLE]);
        }

        #[tokio::test]
        async fn a_wall_clock_stepped_back_mid_wait_does_not_extend_it() {
            let t0 = now_unix_ms();
            let clock = Arc::new(AtomicU64::new(t0));
            let h = harness_with(
                booting_fleet(&["cairn-release"]),
                clock.clone(),
                releasing(Arc::new(AtomicUsize::new(0))),
            )
            .await;
            let ticks = clock.clone();
            h.settle.then(move |_, _| {
                ticks.store(t0 - 60 * MINUTE_MS, Ordering::SeqCst);
            });
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (_, legs) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert_eq!(row(&legs, "all", "plan").state, "deferred");
            assert_eq!(
                h.settle.asked(),
                [PUBLISHER_SETTLE, PUBLISHER_SETTLE - Duration::from_secs(5)]
            );
        }

        #[tokio::test]
        async fn a_release_whose_publishers_are_measured_does_not_wait() {
            let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
            h.settle.forbid();
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, _) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
        }

        #[tokio::test]
        async fn a_release_publishes_each_platform_as_it_finishes_and_ends_complete() {
            let probes = Arc::new(AtomicUsize::new(0));
            let h = harness(release_fleet(), releasing(probes.clone())).await;
            hold(&h, &format!("{MAC} build"), "linux verify");
            hold(&h, &format!("{WIN} build"), "macos-linux verify");
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            assert!(
                legs.iter()
                    .all(|row| row.state == "succeeded" && row.mode == "live"),
                "{:#?}",
                states(&legs)
            );
            let order: Vec<(String, String)> = legs
                .iter()
                .map(|row| (row.target.clone(), row.leg.clone()))
                .collect();
            let expected: Vec<(String, String)> = [
                ("all", "plan"),
                ("all", "tag"),
                (MAC, "build"),
                (MAC, "sign"),
                (MAC, "publish"),
                (LINUX, "build"),
                (LINUX, "publish"),
                (WIN, "build"),
                ("all", "mirror"),
                ("linux", "combine"),
                ("linux", "publish"),
                ("linux", "verify"),
                ("macos-linux", "combine"),
                ("macos-linux", "publish"),
                ("macos-linux", "verify"),
                ("all", "combine"),
                ("all", "publish"),
                ("all", "verify"),
            ]
            .into_iter()
            .map(|(target, leg)| (target.to_string(), leg.to_string()))
            .collect();
            assert_eq!(order, expected);
            assert_eq!(
                row(&legs, WIN, "build").log_ref.as_deref(),
                Some("cairn://p/cairn/publish/rel-1/x86_64-pc-windows-msvc/build/log")
            );
            assert_eq!(
                row(&legs, MAC, "publish").assets[0].name,
                "cairn_1.2.3_aarch64.dmg"
            );
            assert_eq!(probes.load(Ordering::SeqCst), 2);
            assert_eq!(effects.tags.load(Ordering::SeqCst), 1);
            let placed = h.placed();
            assert!(placed.iter().all(|placed| placed.custody
                == Some(PublicationCustody {
                    publisher_required: true,
                    kind: PublicationKind::DesktopRelease,
                })));
            let names = names(&h);
            let at = |name: &str| names.iter().position(|placed| placed == name).unwrap();
            let windows: Vec<_> = placed
                .iter()
                .filter(|leg| leg.name == "publish x86_64-pc-windows-msvc build")
                .collect();
            assert_eq!(windows.len(), 2);
            for poll in windows {
                assert!(poll
                    .command
                    .contains("desktop-release-leg.ts windows-status "));
                assert_eq!(
                    poll.checkpoint_name,
                    "publish desktopRelease x86_64-pc-windows-msvc build"
                );
            }
            assert_eq!(
                placed[at("publish x86_64-unknown-linux-gnu build")].checkpoint_name,
                "publish desktopRelease x86_64-unknown-linux-gnu build"
            );
            assert_eq!(
                placed[at("publish aarch64-apple-darwin build")].checkpoint_name,
                "publish desktopRelease aarch64-apple-darwin build"
            );
            assert_eq!(names[0], "publish all plan");
            assert_eq!(legs_named(&h, "combine"), ["linux", "macos-linux", "all"]);
            assert_eq!(legs_named(&h, "verify"), ["linux", "macos-linux", "all"]);
            assert_eq!(legs_named(&h, "mirror"), ["all"]);
            assert!(at("publish linux combine") > at("publish all mirror"));
            for leg in placed
                .iter()
                .filter(|leg| leg.name.ends_with("combine") || leg.name.ends_with("verify"))
            {
                let pass = leg.name.split(' ').nth(1).unwrap();
                let asked = leg.command.split_once(" --pass ").map(|(_, asked)| asked);
                assert_eq!(asked.unwrap_or("all"), pass, "{}", leg.command);
            }
            assert_eq!(names.last().unwrap(), "publish all verify");
            let mirror = &placed[at("publish all mirror")];
            let mirror_env = "CAIRN_RELEASE_TAG_B64";
            assert_eq!(
                mirror
                    .env
                    .iter()
                    .find(|(key, _)| key == mirror_env)
                    .unwrap()
                    .1,
                "YW5ub3RhdGVkIHRhZyBmaXh0dXJlCg==",
            );
            assert!(placed
                .iter()
                .filter(|leg| leg.name != mirror.name)
                .all(|leg| leg.env.iter().all(|(key, _)| key != mirror_env)));
            let (prefix, script) = mirror
                .command
                .split_once("\nbun scripts/desktop-release-leg.ts mirror ")
                .unwrap();
            assert!(prefix.contains("git update-ref 'refs/tags/v1.2.3'"));
            assert!(script.contains(&format!("--commit {}", "c".repeat(40))));
            let combine = placed
                .iter()
                .find(|placed| placed.name == "publish all combine")
                .unwrap();
            let expect: Value = serde_json::from_str(
                &combine
                    .env
                    .iter()
                    .find(|(key, _)| key == "CAIRN_DESKTOP_EXPECT")
                    .unwrap()
                    .1,
            )
            .unwrap();
            for target in desktop::DESKTOP_TARGETS {
                assert_eq!(expect[target].as_array().unwrap().len(), 1, "{expect}");
            }
            let expected_by = |pass: &str| -> Vec<String> {
                let name = format!("publish {pass} combine");
                let combine = placed.iter().find(|leg| leg.name == name).unwrap();
                let expect: BTreeMap<String, Value> =
                    serde_json::from_str(&combine.env[0].1).unwrap();
                expect.into_keys().collect()
            };
            assert_eq!(expected_by("linux"), [LINUX]);
            assert_eq!(expected_by("macos-linux"), [MAC, LINUX]);
            let notes = effects.notes();
            assert_eq!(notes.len(), 2, "{notes:?}");
            assert!(notes
                .iter()
                .all(|(_, urgency)| *urgency == DeliveryUrgency::Passive));
            assert!(notes[0].0.contains("Linux live and verified"), "{notes:?}");
            assert!(notes[0].0.contains("Windows building"), "{notes:?}");
            assert!(notes[1].0.contains("Cairn 1.2.3 is published"));
            let progress = ledger::get(&h.db, "rel-1").await.unwrap().unwrap().summary;
            assert!(progress.unwrap().starts_with(
                "Cairn 1.2.3 so far: macOS live and verified; Linux live and verified; Windows"
            ));
        }

        #[tokio::test]
        async fn targets_that_finish_during_a_pass_wait_for_the_next_one() {
            let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(1)))).await;
            hold(&h, &format!("{MAC} build"), "linux combine");
            hold(&h, &format!("{WIN} build"), "linux combine");
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, _) = release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            let names = names(&h);
            let mut open = 0;
            for name in &names {
                open += i32::from(name.ends_with("combine"));
                assert!(open <= 1, "two passes at once: {names:?}");
                open -= i32::from(name.ends_with("verify"));
            }
            assert_eq!(legs_named(&h, "combine").last().unwrap(), "all");
        }

        #[tokio::test]
        async fn a_failed_windows_job_leaves_a_release_reported_as_partial() {
            let releasing = releasing(Arc::new(AtomicUsize::new(0)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish x86_64-pc-windows-msvc build" => (
                            1,
                            result(json!({"leg": "build", "target": WIN, "error": "the Windows GitHub job failed: run 7"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            hold(&h, &format!("{WIN} build"), "macos-linux verify");
            hold(&h, &format!("{MAC} build"), "linux verify");
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert_eq!(
                    summary,
                    "Cairn 1.2.3 partially released: macOS live and verified; Linux live and verified; Windows not released: exit 1: the Windows GitHub job failed: run 7 (Windows did not publish)"
                );
            for leg in ["combine", "publish", "verify"] {
                assert_eq!(row(&legs, "all", leg).state, "deferred", "{leg}");
            }
            assert_eq!(
                ledger::version_release_state(&h.db, "p", "1.2.3")
                    .await
                    .unwrap(),
                (false, true)
            );
            let notes = queued_notes(&effects);
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(
                notes[0].contains("rerun the Windows GitHub job"),
                "{notes:?}"
            );
        }

        #[tokio::test]
        async fn a_partial_release_resumes_with_only_its_missing_platform() {
            let releasing = releasing(Arc::new(AtomicUsize::new(1)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all plan" => (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"version": "1.2.3", "published": true, "releaseUrl": "https://example.test/v1.2.3", "targets": [
                                    {"target": MAC, "published": {"live": true, "assets": assets("cairn_1.2.3_aarch64.dmg")}},
                                    {"target": LINUX, "published": {"live": true, "assets": assets("cairn_1.2.3_amd64.deb")}},
                                    {"target": WIN},
                                ]})
                            ),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            assert_eq!(legs_named(&h, "build"), [WIN]);
            assert_eq!(legs_named(&h, "verify"), ["macos-linux", "all"]);
            assert_eq!(legs_named(&h, "combine"), ["all"]);
            assert!(legs_named(&h, "mirror").is_empty());
            assert!(!legs.iter().any(|row| row.leg == "mirror"));
            assert_eq!(row(&legs, MAC, "publish").state, "succeeded");
            let combine = h
                .placed()
                .into_iter()
                .find(|leg| leg.name == "publish all combine")
                .unwrap();
            for target in desktop::DESKTOP_TARGETS {
                assert!(combine.env[0].1.contains(target), "{:?}", combine.env);
            }
        }

        #[tokio::test]
        async fn a_failed_mirror_publishes_nothing_and_stops_waiting_for_windows() {
            let waiting = releasing(Arc::new(AtomicUsize::new(1)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all mirror" => (
                            1,
                            result(json!({"leg": "mirror", "target": "all", "error": "push refused"})),
                        ),
                        "publish x86_64-pc-windows-msvc build" => (
                            plan::EXIT_DEFERRED,
                            result(json!({"leg": "build", "target": WIN, "deferred": "waiting for the msi"})),
                        ),
                        other => waiting(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(600)).await;
            assert!(summary.contains("release stopped:"), "{summary}");
            assert!(summary.contains("mirror did not succeed"), "{summary}");
            assert!(legs_named(&h, "combine").is_empty());
            assert_eq!(row(&legs, MAC, "publish").state, "succeeded");
            assert!(row(&legs, WIN, "build")
                .reason
                .as_deref()
                .unwrap()
                .contains("the release stopped before Windows finished"));
            assert!(legs.iter().all(|row| row.state != "queued"), "{legs:?}");
        }

        #[tokio::test]
        async fn a_target_that_does_not_sign_never_holds_back_the_others() {
            let probes = Arc::new(AtomicUsize::new(0));
            let releasing = releasing(probes);
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish aarch64-apple-darwin build" => (
                            1,
                            [
                                ok("build", MAC, None),
                                result(json!({"leg": "sign", "target": MAC, "error": "codesign: the leaf authority is not the signing identity"})),
                            ]
                            .concat(),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(
                summary.starts_with("Cairn 1.2.3 partially released: macOS not released: codesign"),
                "{summary}"
            );
            assert!(summary.ends_with("(macOS did not publish)"), "{summary}");
            assert_eq!(row(&legs, MAC, "build").state, "succeeded");
            assert_eq!(row(&legs, MAC, "sign").state, "failed");
            let publish = row(&legs, MAC, "publish");
            assert_eq!(publish.state, "deferred");
            assert!(publish
                .reason
                .as_deref()
                .unwrap()
                .contains("sign did not succeed"));
            assert_eq!(row(&legs, LINUX, "publish").state, "succeeded");
            for leg in ["combine", "publish", "verify"] {
                let row = row(&legs, "all", leg);
                assert_eq!(row.state, "deferred", "{leg}");
                assert!(row
                    .reason
                    .as_deref()
                    .unwrap()
                    .contains("macOS did not publish"));
            }
            assert_eq!(legs_named(&h, "verify").last().unwrap(), "linux-windows");
            let notes = queued_notes(&effects);
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(
                notes[0].contains("aarch64-apple-darwin sign failed"),
                "{}",
                notes[0]
            );
            assert!(notes[0].contains("Log: cairn://"));
        }

        #[tokio::test]
        async fn a_retry_carries_the_targets_an_earlier_attempt_published() {
            let probes = Arc::new(AtomicUsize::new(1));
            let h = harness(release_fleet(), releasing(probes)).await;
            let earlier = claim(&h, "rel-0", "live").await;
            ledger::add_leg(&h.db, &earlier.id, MAC, "publish", 4, "live")
                .await
                .unwrap();
            let carried: Vec<LegAsset> =
                serde_json::from_value(assets("cairn_1.2.3_aarch64.dmg")).unwrap();
            ledger::update_leg(
                &h.db,
                &earlier.id,
                MAC,
                "publish",
                LegUpdate {
                    state: Some("succeeded".into()),
                    ended_at: Some(1),
                    assets: Some(carried.clone()),
                    ..LegUpdate::default()
                },
            )
            .await
            .unwrap();
            ledger::settle(&h.db, &earlier.id, "a target did not publish", 2)
                .await
                .unwrap();
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            assert!(!names(&h).contains(&"publish aarch64-apple-darwin build".to_string()));
            assert!(!legs
                .iter()
                .any(|row| row.target == MAC && row.leg != "publish"));
            let publish = row(&legs, MAC, "publish");
            assert_eq!(
                (publish.state.as_str(), &publish.assets),
                ("succeeded", &carried)
            );
        }

        #[tokio::test]
        async fn a_tag_at_another_commit_stops_the_release() {
            let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Err(
                "origin's v1.2.3 names dddd, not cccc: a release tag never moves".into(),
            ));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(
                summary.contains("the release tag was not ready for mirroring"),
                "{summary}"
            );
            assert_eq!(row(&legs, "all", "tag").state, "failed");
            assert_eq!(names(&h), ["publish all plan"]);
            assert!(legs
                .iter()
                .filter(|row| row.leg != "plan" && row.leg != "tag")
                .all(|row| row.state == "deferred"));
            assert_eq!(effects.notes().len(), 1);
        }

        #[tokio::test]
        async fn windows_that_never_finishes_is_deferred_at_the_bound() {
            let probes = Arc::new(AtomicUsize::new(0));
            let releasing = releasing(Arc::new(AtomicUsize::new(0)));
            let counted = probes.clone();
            let h = harness(
                release_fleet(),
                Box::new(move |name: &str| {
                    if name == "publish x86_64-pc-windows-msvc build" {
                        counted.fetch_add(1, Ordering::SeqCst);
                    }
                    releasing(name)
                }),
            )
            .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) = release(&h, &publication, &effects, Duration::ZERO).await;
            assert_eq!(probes.load(Ordering::SeqCst), 1);
            assert!(summary.contains("Windows did not publish"), "{summary}");
            let windows = row(&legs, WIN, "build");
            assert_eq!(windows.state, "deferred");
            assert!(windows
                .reason
                .as_deref()
                .unwrap()
                .contains("did not finish within"));
        }

        #[tokio::test]
        async fn a_release_already_published_by_this_pipeline_resumes_at_verify() {
            let releasing = releasing(Arc::new(AtomicUsize::new(1)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all plan" => (
                            0,
                            format!(
                                "{}{}\n",
                                plan::PLAN_RESULT_MARKER,
                                json!({"version": "1.2.3", "published": true, "releaseUrl": "https://github.com/bleugreenlab/cairn/releases/tag/v1.2.3"})
                            ),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::AlreadyThere));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("succeeded"), "{summary}");
            let rows: Vec<(String, String, String)> = legs
                .iter()
                .map(|row| (row.target.clone(), row.leg.clone(), row.state.clone()))
                .collect();
            let succeeded =
                |leg: &str| ("all".to_string(), leg.to_string(), "succeeded".to_string());
            assert_eq!(
                rows,
                [succeeded("plan"), succeeded("tag"), succeeded("verify")]
            );
            assert_eq!(names(&h), ["publish all plan", "publish all verify"]);
            assert_eq!(effects.tags.load(Ordering::SeqCst), 1);
        }

        #[tokio::test]
        async fn a_verify_that_fails_after_the_publish_is_news() {
            let releasing = releasing(Arc::new(AtomicUsize::new(1)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish all verify" => (
                            1,
                            result(json!({"leg": "verify", "target": "all", "error": "releases/latest is v1.2.2"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "live").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("did not verify"), "{summary}");
            assert_eq!(row(&legs, "all", "publish").state, "succeeded");
            assert_eq!(row(&legs, "all", "verify").state, "failed");
            let notes = queued_notes(&effects);
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(notes[0].contains("all verify failed"), "{}", notes[0]);
        }

        #[tokio::test]
        async fn accepted_desktop_releases_queue_and_never_replace_each_other() {
            let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
            let running = claim(&h, "rel-a", "live").await;
            assert_eq!(running.state, "running");
            let accepted = |id: &str, mode: &str, key: &str| NewPublication {
                id: id.into(),
                project_id: "p".into(),
                kind: DESKTOP_RELEASE.into(),
                commit: Some("c".repeat(40)),
                trigger: "accepted".into(),
                requested_by: None,
                force_targets: Vec::new(),
                tool: None,
                mode: mode.into(),
                live_targets: Vec::new(),
                created_at: now_ms(),
                act_id: Some(format!("act-{key}")),
                version: Some("1.2.4".into()),
                start_key: Some(format!("action:{key}")),
                channel: "stable".into(),
            };
            for (id, mode) in [
                ("rel-b", "live"),
                ("rel-c", "live"),
                ("rel-shadow", "shadow"),
            ] {
                let started =
                    ledger::start(&h.db, accepted(id, mode, id), "a newer accepted start")
                        .await
                        .unwrap();
                assert_eq!(started.replaced, None, "{id}");
            }
            let all = ledger::list(&h.db, "p", None, 0).await.unwrap();
            let states: BTreeMap<&str, &str> = all
                .iter()
                .map(|row| (row.id.as_str(), row.state.as_str()))
                .collect();
            assert_eq!(
                states,
                BTreeMap::from([
                    ("rel-a", "running"),
                    ("rel-b", "queued"),
                    ("rel-c", "queued"),
                    ("rel-shadow", "queued"),
                ])
            );
            let replayed = ledger::start(&h.db, accepted("rel-b-again", "live", "rel-b"), "")
                .await
                .unwrap();
            assert_eq!(replayed.publication.id, "rel-b");
            assert_eq!(ledger::list(&h.db, "p", None, 0).await.unwrap().len(), 4);
        }

        #[tokio::test]
        async fn a_failed_rehearsal_is_news() {
            let releasing = releasing(Arc::new(AtomicUsize::new(0)));
            let h = harness(
                    release_fleet(),
                    Box::new(move |name: &str| match name {
                        "publish aarch64-apple-darwin build" => (
                            plan::EXIT_REFUSED,
                            result(json!({"leg": "build", "target": MAC, "refused": "APPLE_API_KEY_ID is not provisioned; nothing is built unsigned"})),
                        ),
                        other => releasing(other),
                    }),
                )
                .await;
            let publication = claim(&h, "rel-1", "shadow").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("rehearsal stopped"), "{summary}");
            assert_eq!(row(&legs, MAC, "build").state, "refused");
            assert_eq!(row(&legs, MAC, "sign").state, "deferred");
            let notes = effects.notes();
            assert_eq!(notes.len(), 1, "{notes:?}");
            assert!(
                notes[0]
                    .0
                    .contains("rehearsal: aarch64-apple-darwin build refused"),
                "{}",
                notes[0].0
            );
            assert_eq!(effects.tags.load(Ordering::SeqCst), 0);
        }

        #[tokio::test]
        async fn a_rehearsal_builds_and_signs_and_touches_nothing_public() {
            let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
            let publication = claim(&h, "rel-1", "shadow").await;
            let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
            let (summary, legs) =
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
            assert!(summary.contains("rehearsal succeeded"), "{summary}");
            let mut got = states(&legs);
            got.sort();
            let shadow = |target: &str, leg: &str| {
                (
                    target.into(),
                    leg.into(),
                    "shadow".into(),
                    "succeeded".into(),
                )
            };
            let mut expected = vec![
                shadow("all", "plan"),
                shadow(MAC, "build"),
                shadow(MAC, "sign"),
                shadow(LINUX, "build"),
            ];
            expected.sort();
            assert_eq!(got, expected);
            assert!(h
                .placed()
                .iter()
                .all(|placed| placed.command.ends_with(" --shadow")));
            assert_eq!(effects.tags.load(Ordering::SeqCst), 0);
            assert!(effects.notes().is_empty());
            assert!(h.interactive_legs().is_empty());
        }

        #[tokio::test]
        async fn a_live_release_places_every_leg_but_its_fleet_builds_as_interactive() {
            for (channel, version) in [("stable", "1.2.3"), ("dev", "1.2.4-dev.5")] {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                let publication = claim_on(&h, "rel-1", "live", channel, version).await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                let (summary, _) =
                    release(&h, &publication, &effects, Duration::from_secs(60)).await;
                assert!(summary.contains("succeeded"), "{summary}");
                let light: Vec<String> = names(&h)
                    .into_iter()
                    .filter(|name| ![MAC, LINUX].contains(&name.split(' ').nth(1).unwrap()))
                    .collect();
                assert!(light.contains(&"publish all verify".to_string()));
                assert_eq!(h.interactive_legs(), light, "{channel}");
                let build = h
                    .requests()
                    .into_iter()
                    .find(|request| request.item.name == "publish aarch64-apple-darwin build")
                    .unwrap();
                assert_eq!(build.priority, CellPriority::ReviewCheck);
                assert_eq!(
                    CellCommandClass::classify(&build.item.command),
                    CellCommandClass::Other,
                    "a classified build is fitted on memory even when interactive"
                );
            }
        }

        mod admission {
            use super::*;
            use cairn_common::executor_protocol::{
                fits, Allowance, AnnouncedRoom, CompileSlots, DeclineReason, DiskRoom,
                HostPressureCondition, MemoryRoom, Need, RoomClosure, RoomScope, RoomShort,
            };

            const GIB: u64 = 1 << 30;

            fn cpu_braked_room() -> AnnouncedRoom {
                AnnouncedRoom {
                    slots: CompileSlots::of(32),
                    compiling: 0,
                    test_cores: 0,
                    standing: Default::default(),
                    cores: Allowance {
                        limit: 32,
                        committed: 0,
                    },
                    memory: Some(MemoryRoom {
                        available_bytes: 80 * GIB,
                        owed_bytes: 0,
                        total_bytes: 125 * GIB,
                    }),
                    memory_budget: None,
                    disk: Some(DiskRoom {
                        free_bytes: 500 * GIB,
                        watermark_bytes: 2 * GIB,
                        reserved_bytes: 0,
                        inodes: None,
                    }),
                    disk_budget: None,
                    reclaimable_memory_bytes: 0,
                    alone: None,
                    cell_room: None,
                    provisioning: Vec::new(),
                    holds: Vec::new(),
                    closures: vec![RoomClosure {
                        scope: RoomScope::NonInteractive,
                        reason: DeclineReason::Pressure,
                        detail: None,
                        disk: None,
                        conditions: vec![HostPressureCondition::CpuUtilization {
                            utilization: 0.83,
                            entry_utilization: 0.90,
                            clear_utilization: 0.75,
                            state_since_unix_ms: 1_000,
                            measured_at_unix_ms: 2_000,
                            attribution: None,
                        }],
                    }],
                    transient_work: None,
                }
            }

            fn need_of(planned: PlannedCheckRequest, room: &AnnouncedRoom) -> Need {
                let batch = planned
                    .into_batch(cairn_common::executor_protocol::MutationPolicy::PureVerdict);
                let request = cairn_core::execution::wire::build_check_batch_wire(
                    &batch,
                    "request".into(),
                    "attempt".into(),
                    batch.items[0].executor.clone(),
                    batch.items[0].verdict_platforms.clone(),
                    Vec::new(),
                )
                .request;
                Need::of(
                    &request.resource_reservation,
                    request.command_class,
                    cairn_fleet::eligibility::admission_kind(&request),
                    request.priority == CellPriority::AgentInteractive,
                    cairn_fleet::eligibility::pipe_floor_work(&request),
                    true,
                    None,
                    room.slots,
                )
            }

            async fn placed_by(mode: &str, leg: &str) -> PlannedCheckRequest {
                let h = harness(release_fleet(), releasing(Arc::new(AtomicUsize::new(0)))).await;
                let publication = claim(&h, "rel-1", mode).await;
                let effects = FakeEffects::tagging(Ok(ReleaseTag::Pushed));
                release(&h, &publication, &effects, Duration::from_secs(60)).await;
                h.requests()
                    .into_iter()
                    .find(|request| request.item.name == leg)
                    .unwrap()
            }

            #[tokio::test]
            async fn a_cpu_braked_publisher_admits_the_light_legs_and_holds_the_rest() {
                let room = cpu_braked_room();
                for leg in [
                    "publish all plan",
                    "publish x86_64-pc-windows-msvc build",
                    "publish all combine",
                ] {
                    let need = need_of(placed_by("live", leg).await, &room);
                    assert_eq!(fits(&room, &need), Ok(()), "{leg}");
                }
                for (mode, leg) in [
                    ("shadow", "publish all plan"),
                    ("live", "publish x86_64-unknown-linux-gnu build"),
                ] {
                    let need = need_of(placed_by(mode, leg).await, &room);
                    assert!(
                        matches!(fits(&room, &need), Err(RoomShort::Pressure(_))),
                        "{mode} {leg}"
                    );
                }
            }

            #[tokio::test]
            async fn a_light_leg_is_still_held_by_a_full_disk_and_a_closed_machine() {
                let mut full = cpu_braked_room();
                let need = need_of(
                    placed_by("live", "publish x86_64-pc-windows-msvc build").await,
                    &full,
                );
                full.disk.as_mut().unwrap().free_bytes = GIB;
                assert!(matches!(fits(&full, &need), Err(RoomShort::Disk(_))));

                let mut closed = cpu_braked_room();
                closed.closures.push(RoomClosure {
                    scope: RoomScope::Everything,
                    reason: DeclineReason::Disk,
                    detail: Some("standing storage stop".into()),
                    disk: None,
                    conditions: Vec::new(),
                });
                assert!(matches!(fits(&closed, &need), Err(RoomShort::Closed(_))));
            }
        }
    }
}
