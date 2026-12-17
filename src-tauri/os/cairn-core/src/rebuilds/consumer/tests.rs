use super::*;
use crate::operator_requests as requests;
use crate::orchestrator::OrchestratorBuilder;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::{FileOperatorRequest, OperatorRequest};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use std::sync::Mutex;

fn commit(letter: char) -> String {
    letter.to_string().repeat(40)
}

#[derive(Clone)]
enum Bootout {
    Removes,
    Fails(String),
    LeavesLoaded,
}

struct FakeLaunchd {
    job: Mutex<ActorJob>,
    bootstraps: Mutex<Vec<PathBuf>>,
    bootouts: Mutex<usize>,
    bootout: Mutex<Bootout>,
}

impl FakeLaunchd {
    fn new(state: ActorState) -> Arc<Self> {
        Arc::new(Self {
            job: Mutex::new(state.into()),
            bootstraps: Mutex::new(vec![]),
            bootouts: Mutex::new(0),
            bootout: Mutex::new(Bootout::Removes),
        })
    }
    fn set(&self, state: ActorState) {
        *self.job.lock().unwrap() = state.into();
    }
    /// An exited definition that ran `script` as its actor, as launchctl prints it.
    fn exited(&self, script: &Path) {
        self.ended(script, "last exit code = 0");
    }
    /// A definition whose process the kernel killed: no exit code is printed.
    fn killed(&self, script: &Path) {
        self.ended(
            script,
            "last exit reason = JETSAM_REASON_MEMORY_PERPROCESSLIMIT",
        );
    }
    /// A staged actor script runs under the shared runtime beside its rebuild
    /// directory, and only the script argument says which attempt it was. Any
    /// other path is a foreign definition's own program.
    fn ended(&self, launched: &Path, last_exit: &str) {
        let (program, arguments) =
            if launched.file_name() == Some(std::ffi::OsStr::new(ACTOR_SCRIPT)) {
                let runtime = launched
                    .parent()
                    .and_then(Path::parent)
                    .map(crate::rebuilds::actor_runtime_path)
                    .unwrap()
                    .display()
                    .to_string();
                let arguments = vec![
                    runtime.clone(),
                    launched.display().to_string(),
                    "--actor".into(),
                    launched.with_file_name("spec.json").display().to_string(),
                ];
                (runtime, arguments)
            } else {
                let program = launched.display().to_string();
                (program.clone(), vec![program])
            };
        *self.job.lock().unwrap() = ActorJob {
            state: ActorState::Exited,
            pid: None,
            program: Some(program),
            arguments,
            last_exit: Some(last_exit.into()),
        };
    }
    fn answer_bootout(&self, answer: Bootout) {
        *self.bootout.lock().unwrap() = answer;
    }
    fn bootstraps(&self) -> usize {
        self.bootstraps.lock().unwrap().len()
    }
    fn bootouts(&self) -> usize {
        *self.bootouts.lock().unwrap()
    }
    fn state_now(&self) -> ActorState {
        self.job.lock().unwrap().state
    }
}

#[async_trait]
impl Launchd for FakeLaunchd {
    async fn state(&self) -> ActorJob {
        self.job.lock().unwrap().clone()
    }
    async fn bootstrap(&self, plist: &Path) -> Result<(), String> {
        self.bootstraps.lock().unwrap().push(plist.to_path_buf());
        self.set(ActorState::Running);
        Ok(())
    }
    async fn bootout(&self) -> Result<(), String> {
        *self.bootouts.lock().unwrap() += 1;
        let answer = self.bootout.lock().unwrap().clone();
        match answer {
            Bootout::Removes => {
                self.set(ActorState::Absent);
                Ok(())
            }
            Bootout::Fails(text) => Err(text),
            Bootout::LeavesLoaded => Ok(()),
        }
    }
}

/// A linear history a <- b <- c, with main at b.
struct FixedSource;

#[async_trait]
impl SourceStore for FixedSource {
    async fn resolve(&self, _: &Orchestrator) -> Result<Source, String> {
        Ok(Source {
            project_id: "project".into(),
            project_key: "project".into(),
            checkout: PathBuf::from("/nonexistent/checkout"),
            main_commit: commit('b'),
        })
    }
    async fn resolve_commit(
        &self,
        _: &Orchestrator,
        _: &Source,
        revision: &str,
    ) -> Result<String, CommitRefusal> {
        [commit('a'), commit('b'), commit('c')]
            .into_iter()
            .find(|known| known.starts_with(revision))
            .ok_or_else(|| CommitRefusal::Unresolvable(format!("unknown commit {revision}")))
    }
    async fn contains(
        &self,
        _: &Orchestrator,
        _: &Source,
        ancestor: &str,
        descendant: &str,
    ) -> Result<bool, String> {
        let history = [commit('a'), commit('b'), commit('c')];
        let position = |c: &str| history.iter().position(|h| h == c);
        match (position(ancestor), position(descendant)) {
            (Some(a), Some(d)) => Ok(a <= d),
            _ => Err("unknown commit".into()),
        }
    }
    async fn commits_since(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
    ) -> Result<CommitsSince, String> {
        Ok(CommitsSince::default())
    }
    async fn signing_identity(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
    ) -> Result<String, String> {
        Ok("Developer ID Application: Test".into())
    }
    async fn object_repository(&self, _: &Orchestrator, _: &Source) -> Result<PathBuf, String> {
        Ok(PathBuf::from("/nonexistent/store"))
    }
}

pub(crate) struct Fixture {
    orch: Orchestrator,
    root: PathBuf,
    launchd: Arc<FakeLaunchd>,
    pub(crate) consumer: Arc<RebuildConsumer>,
}

impl Fixture {
    pub(crate) fn host(&self) -> &RebuildHost {
        &self.consumer.host
    }
    fn journal(&self, id: &str) -> PathBuf {
        self.host().rebuilds.join(format!("{id}.jsonl"))
    }
    pub(crate) fn append(&self, id: &str, body: Value) {
        let mut event = json!({"event": uuid::Uuid::new_v4().to_string(), "rebuild": id, "at": "2026-11-08T15:00:00Z"});
        event
            .as_object_mut()
            .unwrap()
            .extend(body.as_object().unwrap().clone());
        let mut file = OpenOptions::new()
            .append(true)
            .open(self.journal(id))
            .unwrap();
        writeln!(file, "{event}").unwrap();
    }
}

fn host(root: &Path) -> RebuildHost {
    let app = root.join("Cairn.app");
    fs::create_dir_all(app.join("Contents/MacOS")).unwrap();
    fs::create_dir_all(app.join("Contents/Resources/runtime/rebuild")).unwrap();
    fs::write(app.join("Contents/MacOS/bun"), "bun").unwrap();
    fs::write(
        app.join("Contents/Resources/runtime/rebuild/rebuild.js"),
        "actor",
    )
    .unwrap();
    RebuildHost {
        home: root.join("home"),
        rebuilds: root.join("home/rebuilds"),
        launch_agents: root.join("LaunchAgents"),
        app: Some(app),
    }
}

async fn orchestrator(root: &Path) -> Orchestrator {
    let local = LocalDb::open_migrated_for_test(root.join("requests.db"))
        .await
        .unwrap();
    orchestrator_over(root, Arc::new(local)).await
}

async fn orchestrator_over(root: &Path, local: Arc<LocalDb>) -> Orchestrator {
    // One search index per simulated process: the index holds a writer lock.
    let search = Arc::new(
        SearchIndex::open_or_create(root.join(format!("search-{}", uuid::Uuid::new_v4()))).unwrap(),
    );
    OrchestratorBuilder::new(
        Arc::new(DbState::new(local, search)),
        Arc::new(TestServicesBuilder::new().build()),
        root.join("home"),
        crate::surface_testing::surface_ports(),
    )
    .build()
}

async fn seed(orch: &Orchestrator) {
    for statement in [
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/requests',1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Request','active','thread',1,1)",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
    ] {
        orch.db.local.execute(statement, ()).await.unwrap();
    }
}

/// `gate_open` is the production construction; closed is the held path a
/// reviewed `MACOS_FLOOR_PROVEN = false` would give.
async fn fixture_with(state: ActorState, gate_open: bool) -> Fixture {
    let root = tempfile::tempdir().unwrap().keep();
    let orch = orchestrator(&root).await;
    seed(&orch).await;
    let launchd = FakeLaunchd::new(state);
    let consumer = RebuildConsumer::new(host(&root), launchd.clone(), Arc::new(FixedSource));
    let consumer = if gate_open {
        consumer
    } else {
        consumer.with_gate_closed_for_test()
    };
    let consumer = Arc::new(consumer);
    orch.operator_requests.register(consumer.clone()).unwrap();
    Fixture {
        orch,
        root,
        launchd,
        consumer,
    }
}

async fn fixture() -> Fixture {
    fixture_with(ActorState::Absent, true).await
}

/// A rebuild consumer registered on an orchestrator another test module built
/// and seeded with this module's project, issue and run, so one test can join
/// a rebuild to that module's requests.
pub(crate) fn fixture_on(orch: Orchestrator) -> Fixture {
    let root = tempfile::tempdir().unwrap().keep();
    let launchd = FakeLaunchd::new(ActorState::Absent);
    let consumer = Arc::new(RebuildConsumer::new(
        host(&root),
        launchd.clone(),
        Arc::new(FixedSource),
    ));
    orch.operator_requests.register(consumer.clone()).unwrap();
    Fixture {
        orch,
        root,
        launchd,
        consumer,
    }
}

fn operator() -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DeviceOwnerAuthentication,
        VerificationStatus::Verified,
        Some(cairn_common::identity::DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("device_owner_authentication").unwrap(),
        chrono::Utc::now().timestamp_millis(),
        Vec::new(),
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedDesktop,
        Address::Desktop {
            device_id: "test-device".into(),
        },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

async fn file(orch: &Orchestrator) -> OperatorRequest {
    requests::file(
        orch,
        &CallbackRequest {
            run_id: Some("run".into()),
            ..Default::default()
        },
        FileOperatorRequest {
            kind: RequestKind::Rebuild,
            target: None,
            act: None,
            rationale: "verify the landed fix".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap()
    .request
}

async fn accept(orch: &Orchestrator, request: &OperatorRequest) -> Result<OperatorRequest, String> {
    let (principal, appearance) = operator();
    let outcome = requests::accept(
        orch,
        &request.id,
        request.revision,
        request.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
    )
    .await?;
    match outcome {
        cairn_common::requests::AcceptOutcome::Accepted { request } => Ok(request),
        cairn_common::requests::AcceptOutcome::Changed { summary, .. } => {
            Err(format!("changed: {summary}"))
        }
    }
}

async fn get(orch: &Orchestrator, id: &str) -> OperatorRequest {
    request_store::get_request(&orch.db.local, id)
        .await
        .unwrap()
        .unwrap()
}

/// File, accept and deliver the dispatch intent: the one way in.
pub(crate) async fn launched(f: &Fixture) -> (OperatorRequest, String) {
    let request = file(&f.orch).await;
    let accepted = accept(&f.orch, &request).await.unwrap();
    crate::operator_requests::delivery::drain_once(&f.orch)
        .await
        .unwrap();
    let attempt = &accepted.attempts.last().unwrap().acceptance.attempt_id;
    (get(&f.orch, &request.id).await, rebuild_id(attempt))
}

// Holding request dispatch again is a reviewed change to this line and the
// constant: the proof is cairn/6384 comment #13, at main 0c29467f.
const _: () = assert!(
    MACOS_FLOOR_PROVEN,
    "the cairn/6384 floor proof is posted; rebuild dispatch is open on macOS"
);

#[tokio::test]
async fn a_held_consumer_refuses_filing_acceptance_and_launch() {
    let f = fixture_with(ActorState::Absent, false).await;
    // Availability: the kind is UNAVAILABLE, so a requesting thread is refused
    // at once by name instead of leaving a card that can never be accepted.
    requests::file(
        &f.orch,
        &CallbackRequest {
            run_id: Some("run".into()),
            ..Default::default()
        },
        FileOperatorRequest {
            kind: RequestKind::Rebuild,
            target: None,
            act: None,
            rationale: "verify the landed fix".into(),
            waiting: vec![],
            requirements: Default::default(),
        },
    )
    .await
    .unwrap_err();

    // validate_snapshot: an acceptance shaped exactly like a real one refuses.
    let open = fixture().await;
    let request = file(&open.orch).await;
    let accepted = accept(&open.orch, &request).await.unwrap();
    let acceptance = accepted.attempts.last().unwrap().acceptance.clone();
    f.consumer
        .validate_snapshot(&f.orch, &acceptance)
        .await
        .unwrap_err();

    // launch: a claimed context handed to the gated consumer stages nothing.
    crate::operator_requests::delivery::drain_once(&open.orch)
        .await
        .unwrap();
    let attempt = get(&open.orch, &request.id)
        .await
        .attempts
        .last()
        .unwrap()
        .clone();
    let context = recover_claimed_request(
        &open.orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        open.orch.operator_requests.consumer(KIND).unwrap(),
    )
    .await
    .unwrap();
    let id = rebuild_id(&attempt.acceptance.attempt_id);
    let gated = RebuildConsumer::new(
        open.consumer.host.clone(),
        f.launchd.clone(),
        Arc::new(FixedSource),
    )
    .with_gate_closed_for_test();
    gated.launch(&open.orch, &context, &id).await.unwrap_err();
    assert_eq!(f.launchd.bootstraps(), 0);
    assert!(!f.host().launch_agents.exists());
}

#[tokio::test]
async fn an_accepted_request_launches_the_actor_once_from_its_claimed_attempt() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    assert_eq!(request.state, RequestState::Acting);
    assert_eq!(f.launchd.bootstraps(), 1);
    let attempt = request.attempts.last().unwrap();
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    let launch = row.launch.unwrap();
    assert_eq!(launch.attempt_id, attempt.acceptance.attempt_id);
    assert_eq!(
        launch.authorization_event_id,
        attempt.authorization_event_id
    );
    assert_eq!(launch.commit, commit('b'));
    assert!(launch.bootstrap_requested_at.is_some());
    assert_eq!(row.attempt_id.as_deref(), Some(launch.attempt_id.as_str()));

    let spec: Value = serde_json::from_str(
        &fs::read_to_string(f.host().rebuilds.join(&id).join("spec.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(spec["commit"], commit('b'));
    // The store the acceptance was checked against, never a network remote.
    assert_eq!(spec["origin"], "/nonexistent/store");
    assert_eq!(spec["request"]["attemptId"], attempt.acceptance.attempt_id);
    assert_eq!(
        spec["request"]["authorizationEventId"],
        attempt.authorization_event_id
    );
    assert_eq!(spec["request"]["rebuildId"], id);
    assert_eq!(
        spec["request"]["factsVersion"],
        attempt.acceptance.facts_version
    );
    // A reference, never a bearer.
    let text = spec.to_string();
    for secret in ["binding", "appearance", "MCP_SECRET", "claim"] {
        assert!(!text.contains(secret), "{secret}");
    }
    let plist =
        fs::read_to_string(f.host().launch_agents.join(format!("{ACTOR_LABEL}.plist"))).unwrap();
    assert!(plist.contains(&format!("<string>{ACTOR_LABEL}</string>")));
    assert!(plist.contains("--actor"));
    // Every rebuild runs the one stable bun; the attempt's own directory holds
    // its script and evidence, and no copy of bun.
    let runtime = crate::rebuilds::actor_runtime_path(&f.host().rebuilds);
    assert!(plist.contains(&format!("<string>{}</string>", runtime.display())));
    assert_eq!(fs::read_to_string(&runtime).unwrap(), "bun");
    assert!(plist.contains(&format!(
        "<string>{}</string>",
        staged_script(&f, &id).display()
    )));
    assert!(!f
        .host()
        .rebuilds
        .join(&id)
        .join(crate::rebuilds::ACTOR_RUNTIME)
        .exists());
    assert!(!plist.contains("CAIRN_MCP_SECRET") && !plist.contains("CAIRN_RUN_ID"));
    let mode = fs::metadata(f.journal(&id)).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode, 0o600);

    // Redelivery and reconciliation never start a second actor.
    crate::operator_requests::delivery::drain_once(&f.orch)
        .await
        .unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(f.launchd.bootstraps(), 1);
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Acting);
}

#[tokio::test]
async fn the_launch_refuses_while_the_label_is_loaded_by_anyone() {
    for state in [ActorState::Running, ActorState::Unknown] {
        let f = fixture_with(state, true).await;
        let (request, id) = launched(&f).await;
        assert_eq!(f.launchd.bootstraps(), 0, "{state:?}");
        // A running or unreadable label is never booted out.
        assert_eq!(f.launchd.bootouts(), 0, "{state:?}");
        // Nothing was launched, so the refusal settles and the request reopens.
        assert_eq!(request.state, RequestState::Open, "{state:?}");
        let attempt = request.attempts.last().unwrap();
        assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Failed));
        let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
        assert!(row.launch.unwrap().bootstrap_requested_at.is_none());
        assert!(row.consumer_report.unwrap().acknowledged_at.is_some());
    }
}

/// The staged actor script a launched attempt's definition runs.
fn staged_script(f: &Fixture, id: &str) -> PathBuf {
    f.host().rebuilds.join(id).join(ACTOR_SCRIPT)
}

#[tokio::test]
async fn an_exited_actor_settles_its_attempt_and_is_booted_out() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    f.append(&id, json!({"type":"fact","facts":{"commit": commit('b')}}));
    f.append(
        &id,
        json!({"type":"outcome","outcome":"done","summary":"installed"}),
    );
    // launchd keeps a finished one-shot loaded and not running.
    f.launchd.exited(&staged_script(&f, &id));
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 1);
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Done);
    assert_eq!(f.launchd.bootouts(), 1);
    assert_eq!(f.launchd.state_now(), ActorState::Absent);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    let unload = &row.actor_unloads[..];
    assert_eq!(unload.len(), 1);
    assert_eq!(unload[0].reason, "settled");
    assert_eq!(unload[0].owner.as_deref(), Some(id.as_str()));
    assert!(unload[0].removed);
    assert_eq!(unload[0].last_exit.as_deref(), Some("last exit code = 0"));
    // The report froze from the ledger outcome before the bootout.
    let frozen = row.consumer_report.unwrap();
    assert_eq!(frozen.outcome, RequestAttemptOutcome::Done);
    assert!(frozen.document.get("removedDefinitions").is_none());
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 0);
    assert_eq!(f.launchd.bootouts(), 1);
}

#[tokio::test]
async fn a_bootout_the_reconciler_could_not_finish_is_tried_once() {
    let f = fixture().await;
    let (_, id) = launched(&f).await;
    f.append(
        &id,
        json!({"type":"outcome","outcome":"failed","summary":"build failed"}),
    );
    f.launchd.exited(&staged_script(&f, &id));
    f.launchd.answer_bootout(Bootout::Fails(
        "Boot-out failed: 5: Input/output error".into(),
    ));
    f.consumer.reconcile(&f.orch).await.unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(f.launchd.bootouts(), 1);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    assert!(!row.actor_unloads[0].removed);
    assert!(row.actor_unloads[0]
        .detail
        .as_deref()
        .unwrap()
        .contains("Input/output error"));
    assert_eq!(
        row.consumer_report.unwrap().outcome,
        RequestAttemptOutcome::Failed
    );
}

#[tokio::test]
async fn the_fence_boots_out_a_definition_no_request_launched_and_launches() {
    let f = fixture().await;
    // A hand-run rebuild's leftover: a journalled row with no launch intent.
    let stale = "20261108T193554-1890af";
    create_private_dir(&f.host().rebuilds).unwrap();
    write_private(&f.journal(stale), b"", 0o600).unwrap();
    f.append(
        stale,
        json!({"type":"outcome","outcome":"done","summary":"installed"}),
    );
    f.launchd.exited(&staged_script(&f, stale));
    // The reconciler never adopts or unloads a definition it did not launch.
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(f.launchd.bootouts(), 0);

    let (request, id) = launched(&f).await;
    assert_eq!(f.launchd.bootouts(), 1);
    assert_eq!(f.launchd.bootstraps(), 1);
    assert_eq!(request.state, RequestState::Acting);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    assert_eq!(row.actor_unloads.len(), 1);
    let unload = &row.actor_unloads[0];
    assert_eq!(unload.reason, "fence");
    assert_eq!(unload.owner, None);
    assert!(unload.removed);
    assert_eq!(
        unload.program.as_deref(),
        Some(
            crate::rebuilds::actor_runtime_path(&f.host().rebuilds)
                .display()
                .to_string()
                .as_str()
        )
    );

    // The new actor's own outcome is its report, naming what was removed.
    f.append(&id, json!({"type":"fact","facts":{"commit": commit('b')}}));
    f.append(
        &id,
        json!({"type":"outcome","outcome":"done","summary":"installed"}),
    );
    f.launchd.set(ActorState::Absent);
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 1);
    let after = get(&f.orch, &request.id).await;
    assert_eq!(after.state, RequestState::Done);
    let report = after
        .attempts
        .last()
        .unwrap()
        .report
        .as_ref()
        .unwrap()
        .to_string();
    assert!(report.contains("removedDefinitions"), "{report}");
}

#[tokio::test]
async fn the_fence_settles_an_exited_launched_actor_before_booting_it_out() {
    let f = fixture().await;
    let (earlier, earlier_id) = launched(&f).await;
    f.append(
        &earlier_id,
        json!({"type":"outcome","outcome":"failed","summary":"build failed"}),
    );
    f.launchd.exited(&staged_script(&f, &earlier_id));
    // A later attempt's fence reaches the label before any reconciler pass.
    let attempt = earlier.attempts.last().unwrap();
    let next = "req-next";
    ledger::record_launch_intent(
        &f.orch.db.local,
        next,
        LaunchIntent {
            attempt_id: "next".into(),
            ..intent(&attempt.acceptance, &attempt.authorization_event_id)
        },
    )
    .await
    .unwrap();
    f.consumer.fence(&f.orch, next).await.unwrap();
    assert_eq!(f.launchd.bootouts(), 1);
    let settled = get(&f.orch, &earlier.id).await;
    assert_eq!(settled.state, RequestState::Open);
    assert_eq!(
        settled.attempts.last().unwrap().outcome,
        Some(RequestAttemptOutcome::Failed)
    );
    let row = ledger::get(&f.orch.db.local, next).await.unwrap().unwrap();
    assert_eq!(
        row.actor_unloads[0].owner.as_deref(),
        Some(earlier_id.as_str())
    );
    assert!(row.actor_unloads[0].removed);
}

#[tokio::test]
async fn a_bootout_that_fails_or_leaves_the_job_refuses_the_launch() {
    for (answer, expected) in [
        (
            Bootout::Fails(
                "launchctl bootout exited Some(5): Boot-out failed: 5: Input/output error".into(),
            ),
            "Input/output error",
        ),
        (Bootout::LeavesLoaded, "still shows"),
    ] {
        let f = fixture().await;
        f.launchd.exited(Path::new("/elsewhere/bun"));
        f.launchd.answer_bootout(answer);
        let (request, _) = launched(&f).await;
        assert_eq!(f.launchd.bootstraps(), 0, "{expected}");
        assert_eq!(request.state, RequestState::Open, "{expected}");
        let report = request
            .attempts
            .last()
            .unwrap()
            .report
            .as_ref()
            .unwrap()
            .to_string();
        assert!(report.contains(expected), "{report}");
        assert!(report.contains("/elsewhere/bun"), "{report}");
    }
}

#[tokio::test]
async fn the_launch_refuses_without_an_acting_claimed_attempt() {
    let f = fixture_with(ActorState::Running, true).await;
    let (request, _) = launched(&f).await;
    assert_eq!(request.state, RequestState::Open);
    // A context recovered for the settled attempt cannot launch anything.
    let attempt = request.attempts.last().unwrap();
    let context = recover_claimed_request(
        &f.orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        f.orch.operator_requests.consumer(KIND).unwrap(),
    )
    .await
    .unwrap();
    f.launchd.set(ActorState::Absent);
    assert!(f.consumer.dispatch(&f.orch, &context).await.is_err());
    assert_eq!(f.launchd.bootstraps(), 0);
    assert!(context.recheck(&f.orch).await.is_err());
}

#[tokio::test]
async fn each_actor_outcome_maps_onto_the_request() {
    for (outcome, expected) in [
        ("done", RequestAttemptOutcome::Done),
        ("failed", RequestAttemptOutcome::Failed),
        ("rolled_back", RequestAttemptOutcome::RolledBack),
        ("inconclusive", RequestAttemptOutcome::Inconclusive),
        ("cancelled", RequestAttemptOutcome::Cancelled),
    ] {
        let f = fixture().await;
        let (request, id) = launched(&f).await;
        f.append(
            &id,
            json!({"type":"phase","name":"build","state":"started"}),
        );
        f.append(&id, json!({"type":"fact","facts":{"commit": commit('b')}}));
        f.append(
            &id,
            json!({"type":"outcome","outcome":outcome,"summary":outcome}),
        );
        // Still loaded: the outcome waits for launchd to show the actor gone.
        f.consumer.reconcile(&f.orch).await.unwrap();
        assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Acting);
        f.launchd.set(ActorState::Absent);
        assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 1);
        let after = get(&f.orch, &request.id).await;
        let attempt = after
            .attempts
            .iter()
            .find(|a| rebuild_id(&a.acceptance.attempt_id) == id)
            .unwrap();
        assert_eq!(attempt.outcome.as_ref(), Some(&expected), "{outcome}");
        if expected == RequestAttemptOutcome::Done {
            assert_eq!(after.state, RequestState::Done);
        } else {
            // The attempt stays as it was; the request reopens for a new
            // acceptance. Cancelled is not declined.
            assert_eq!(after.state, RequestState::Open, "{outcome}");
            assert_eq!(attempt.state, RequestState::Failed, "{outcome}");
        }
        // Settled once: later passes report nothing new.
        assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 0);
    }
}

#[tokio::test]
async fn a_done_that_built_another_commit_is_not_success() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    f.append(&id, json!({"type":"fact","facts":{"commit": commit('c')}}));
    f.append(
        &id,
        json!({"type":"outcome","outcome":"done","summary":"done"}),
    );
    f.launchd.set(ActorState::Absent);
    f.consumer.reconcile(&f.orch).await.unwrap();
    let after = get(&f.orch, &request.id).await;
    assert_eq!(after.state, RequestState::Open);
    assert_eq!(
        after.attempts.last().unwrap().outcome,
        Some(RequestAttemptOutcome::Inconclusive)
    );
}

#[tokio::test]
async fn an_actor_that_exits_without_an_outcome_fails_naming_its_phase() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    f.append(
        &id,
        json!({"type":"phase","name":"install","state":"started"}),
    );
    f.launchd.set(ActorState::Unknown);
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Acting);
    // Not running is death evidence, exactly as absent is.
    f.launchd.exited(&staged_script(&f, &id));
    f.consumer.reconcile(&f.orch).await.unwrap();
    let after = get(&f.orch, &request.id).await;
    assert_eq!(after.state, RequestState::Open);
    assert_eq!(f.launchd.bootouts(), 1);
}

#[tokio::test]
async fn a_killed_actor_settles_as_failed_and_is_booted_out() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    f.append(
        &id,
        json!({"type":"phase","name":"build","state":"started"}),
    );
    // Jetsam or SIGKILL leaves no exit code, only launchd's reason for the end.
    f.launchd.killed(&staged_script(&f, &id));
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Open);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    assert_eq!(row.outcome.as_deref(), Some("failed"));
    assert_eq!(
        row.consumer_report.unwrap().outcome,
        RequestAttemptOutcome::Failed
    );
    assert_eq!(f.launchd.bootouts(), 1);
    assert_eq!(
        row.actor_unloads[0].last_exit.as_deref(),
        Some("last exit reason = JETSAM_REASON_MEMORY_PERPROCESSLIMIT")
    );
}

#[tokio::test]
async fn restart_recovery_neither_duplicates_nor_relaunches() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    assert_eq!(f.launchd.bootstraps(), 1);

    // A new runner process over the same database and home.
    let restarted = orchestrator_over(&f.root, f.orch.db.local.clone()).await;
    let launchd = FakeLaunchd::new(ActorState::Running);
    let consumer = Arc::new(RebuildConsumer::new(
        f.consumer.host.clone(),
        launchd.clone(),
        Arc::new(FixedSource),
    ));
    restarted
        .operator_requests
        .register(consumer.clone())
        .unwrap();
    crate::operator_requests::delivery::drain_once(&restarted)
        .await
        .unwrap();
    consumer.reconcile(&restarted).await.unwrap();
    launchd.set(ActorState::Unknown);
    consumer.reconcile(&restarted).await.unwrap();
    assert_eq!(launchd.bootstraps(), 0);
    assert_eq!(
        get(&restarted, &request.id).await.state,
        RequestState::Acting
    );

    f.append(&id, json!({"type":"fact","facts":{"commit": commit('b')}}));
    f.append(
        &id,
        json!({"type":"outcome","outcome":"done","summary":"installed"}),
    );
    launchd.set(ActorState::Absent);
    assert_eq!(consumer.reconcile(&restarted).await.unwrap(), 1);
    assert_eq!(get(&restarted, &request.id).await.state, RequestState::Done);
    assert_eq!(launchd.bootstraps(), 0);
}

#[tokio::test]
async fn a_crash_after_report_and_before_acknowledgement_replays_the_same_receipt() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    f.append(
        &id,
        json!({"type":"outcome","outcome":"failed","summary":"build failed"}),
    );
    f.launchd.set(ActorState::Absent);
    // Do what the reconciler does, then "crash" before acknowledging.
    crate::rebuilds::ingest_once(&f.orch.db.local, &f.host().rebuilds, ActorState::Absent)
        .await
        .unwrap();
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    let frozen = ledger::freeze_report(
        &f.orch.db.local,
        &id,
        decide_report(&row, row.launch.as_ref().unwrap(), ActorState::Absent, 1).unwrap(),
    )
    .await
    .unwrap();
    let attempt = get(&f.orch, &request.id)
        .await
        .attempts
        .last()
        .unwrap()
        .clone();
    let context = recover_claimed_request(
        &f.orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        f.orch.operator_requests.consumer(KIND).unwrap(),
    )
    .await
    .unwrap();
    context
        .report(
            &f.orch,
            &frozen.receipt_id,
            ConsumerReport {
                outcome: frozen.outcome.clone(),
                document: frozen.document.clone(),
                settled: true,
                built_commit: None,
            },
        )
        .await
        .unwrap();
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Open);

    // The restart's pass replays the receipt as its acknowledgement.
    let restarted = orchestrator_over(&f.root, f.orch.db.local.clone()).await;
    let launchd = FakeLaunchd::new(ActorState::Absent);
    let consumer = Arc::new(RebuildConsumer::new(
        f.consumer.host.clone(),
        launchd.clone(),
        Arc::new(FixedSource),
    ));
    restarted
        .operator_requests
        .register(consumer.clone())
        .unwrap();
    assert_eq!(consumer.reconcile(&restarted).await.unwrap(), 1);
    let row = ledger::get(&restarted.db.local, &id)
        .await
        .unwrap()
        .unwrap();
    assert!(row.consumer_report.unwrap().acknowledged_at.is_some());
    let receipts = restarted
        .db
        .local
        .query_opt_i64(
            "SELECT COUNT(*) FROM request_report_receipts WHERE attempt_id=?1",
            (attempt.acceptance.attempt_id.clone(),),
        )
        .await
        .unwrap();
    assert_eq!(receipts, Some(1));
    assert_eq!(consumer.reconcile(&restarted).await.unwrap(), 0);
    assert_eq!(launchd.bootstraps(), 0);
}

#[tokio::test]
async fn a_claim_an_earlier_runner_never_launched_settles_without_a_launch() {
    let f = fixture().await;
    let request = file(&f.orch).await;
    let accepted = accept(&f.orch, &request).await.unwrap();
    let attempt = accepted.attempts.last().unwrap();
    // An earlier process claimed, then died before recording a launch.
    request_store::claim_request(
        &f.orch.db.local,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        "earlier-claim",
        1,
    )
    .await
    .unwrap();
    f.orch
        .db
        .local
        .execute("UPDATE request_attempts SET updated_at=1", ())
        .await
        .unwrap();
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 1);
    let after = get(&f.orch, &request.id).await;
    assert_eq!(after.state, RequestState::Open);
    assert_eq!(f.launchd.bootstraps(), 0);
}

#[tokio::test]
async fn cancel_writes_the_marker_and_is_refused_past_stop_runner() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    let (principal, appearance) = operator();
    f.append(
        &id,
        json!({"type":"phase","name":"build","state":"started"}),
    );
    requests::cancel(&f.orch, &request.id, &principal, &appearance)
        .await
        .unwrap();
    let marker = f.host().rebuilds.join(&id).join("cancel");
    assert!(marker.is_file());
    fs::remove_file(&marker).unwrap();

    f.append(
        &id,
        json!({"type":"phase","name":"build","state":"ended","outcome":"ok"}),
    );
    f.append(
        &id,
        json!({"type":"phase","name":"stop-runner","state":"started"}),
    );
    requests::cancel(&f.orch, &request.id, &principal, &appearance)
        .await
        .unwrap_err();
    assert!(!marker.exists());
    // Cancelling never settles the attempt itself.
    assert_eq!(get(&f.orch, &request.id).await.state, RequestState::Acting);
}

/// cairn/9125: while the actor waits to relaunch, the reconciler holds new
/// operator acts for this Mac and answers with what is running there (here,
/// nothing: `clear`). Relaunch now is accepted only during that wait; the
/// hold stands through stop-runner and ends with the rebuild's outcome.
#[tokio::test]
async fn the_relaunch_wait_holds_acts_answers_the_actor_and_takes_relaunch_now() {
    let f = fixture().await;
    let (request, id) = launched(&f).await;
    let (principal, appearance) = operator();
    let answer = f.host().rebuilds.join(&id).join("relaunch.json");
    let proceed = f.host().rebuilds.join(&id).join("proceed");

    f.append(
        &id,
        json!({"type":"phase","name":"backup","state":"started"}),
    );
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert!(!f.orch.fleet.relaunch_hold_for_test());
    assert!(!answer.exists());
    requests::proceed(&f.orch, &request.id, &principal, &appearance)
        .await
        .unwrap_err();
    assert!(!proceed.exists());

    f.append(
        &id,
        json!({"type":"phase","name":"backup","state":"ended","outcome":"ok"}),
    );
    f.append(
        &id,
        json!({"type":"phase","name":"relaunch-wait","state":"started"}),
    );
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert!(f.orch.fleet.relaunch_hold_for_test());
    let written: Value = serde_json::from_str(&fs::read_to_string(&answer).unwrap()).unwrap();
    assert_eq!(written["clear"], json!(true));
    assert_eq!(written["holding"], json!([]));
    assert!(written["writtenAt"].as_i64().unwrap() > 0);
    requests::proceed(&f.orch, &request.id, &principal, &appearance)
        .await
        .unwrap();
    assert!(proceed.is_file());

    // Between the wait's end and the stop's start, nothing parked may go on.
    f.append(
        &id,
        json!({"type":"phase","name":"relaunch-wait","state":"ended","outcome":"ok"}),
    );
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert!(f.orch.fleet.relaunch_hold_for_test());
    f.append(
        &id,
        json!({"type":"phase","name":"stop-runner","state":"started"}),
    );
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert!(f.orch.fleet.relaunch_hold_for_test());

    f.append(
        &id,
        json!({"type":"outcome","outcome":"failed","summary":"stop-runner failed"}),
    );
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert!(!f.orch.fleet.relaunch_hold_for_test());
}

#[test]
fn facts_carry_timestamps_and_report_checks_without_gating() {
    let observed = 1_800_000_000;
    let facts = assemble_facts(
        FactsInputs {
            source: Source {
                project_id: "project".into(),
                project_key: "cairn".into(),
                checkout: PathBuf::from("/checkout"),
                main_commit: commit('b'),
            },
            running_version: "1.2.3".into(),
            running_build_id: Some("build".into()),
            running_source_commit: Some(commit('a')),
            running_booted_at: Some(observed - 100),
            commits_since: Ok(CommitsSince {
                count: 1,
                capped: false,
                recent: vec![(commit('b'), "land the fix".into())],
            }),
            checks: vec![
                CheckResult {
                    check: "rust-tests".into(),
                    platform: Some("macos".into()),
                    verdict: "failed".into(),
                    complete: true,
                    failure_kind: None,
                    tests_ran: true,
                    commit: commit('b'),
                    ran_at_ms: (observed - 3_600) * 1000,
                },
                CheckResult {
                    check: COMPILE_CHECK.into(),
                    platform: Some("linux".into()),
                    verdict: "failed".into(),
                    complete: true,
                    failure_kind: None,
                    tests_ran: true,
                    commit: commit('a'),
                    ran_at_ms: (observed - 60) * 1000,
                },
            ],
            build_seconds: vec![600, 900, 1200],
            signing_identity: Ok("Developer ID Application: Test".into()),
        },
        observed,
    );
    let doc = &facts.document;
    assert_eq!(doc["observedAt"], observed);
    assert_eq!(doc["checks"][0]["ranAt"], observed - 3_600);
    assert!(doc["checks"][0].get("ageSeconds").is_none());
    assert_eq!(doc["checks"][1]["ranAt"], observed - 60);
    assert_eq!(doc["checks"][1]["verdict"], "failed");
    assert_eq!(doc["compile"][0]["verdict"], "passed");
    assert_eq!(doc["expectedDuration"]["medianBuildSeconds"], 900);
    assert_eq!(doc["commitsSinceRunning"]["count"], 1);
    assert_eq!(doc["running"]["sourceCommit"], commit('a'));
    assert_eq!(doc["signingIdentity"], "Developer ID Application: Test");
    // A failing check is reported, and the candidate is still offered.
    assert_eq!(facts.candidate_commit, Some(commit('b')));
    assert_eq!(facts.policy_project_id.as_deref(), Some("project"));

    let unknown = assemble_facts(
        FactsInputs {
            running_source_commit: None,
            checks: vec![],
            build_seconds: vec![],
            ..FactsInputs {
                source: Source {
                    project_id: "project".into(),
                    project_key: "cairn".into(),
                    checkout: PathBuf::from("/checkout"),
                    main_commit: commit('b'),
                },
                running_version: "1.2.3".into(),
                running_build_id: None,
                running_source_commit: None,
                running_booted_at: None,
                commits_since: Err("unstamped build".into()),
                checks: vec![],
                build_seconds: vec![],
                signing_identity: Err("no identity".into()),
            }
        },
        observed,
    );
    let doc = &unknown.document;
    assert!(doc["commitsSinceRunning"]["unknown"].is_string());
    assert!(doc["expectedDuration"]["unknown"].is_string());
    assert!(doc["compile"]["unknown"].is_string());
    assert!(doc["signingIdentity"]["unknown"].is_string());
}

#[test]
fn the_runner_bundle_and_plist_are_read_exactly() {
    assert_eq!(
        installed_bundle(Path::new(
            "/Applications/Cairn.app/Contents/MacOS/cairn-orch"
        )),
        Some(PathBuf::from("/Applications/Cairn.app"))
    );
    assert_eq!(
        installed_bundle(Path::new("/repo/src-tauri/target/debug/cairn-orch")),
        None
    );
    let plist = actor_plist(
        &["/a&b/bun".into()],
        &[("K".into(), "<v>".into())],
        Path::new("/log"),
    );
    assert!(plist.contains("<string>/a&amp;b/bun</string>"));
    assert!(plist.contains("<string>&lt;v&gt;</string>"));
    assert!(signing_identity_of(r#"{"bundle":{"macOS":{"signingIdentity":"-"}}}"#).is_err());
}

fn git_in(dir: &Path, args: &[&str]) -> String {
    let output = std::process::Command::new("git")
        .current_dir(dir)
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@example.com",
            "-c",
            "commit.gpgsign=false",
        ])
        .args(args)
        .output()
        .unwrap();
    assert!(
        output.status.success(),
        "git {args:?}: {}",
        String::from_utf8_lossy(&output.stderr)
    );
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

/// A non-bare repository whose one commit holds `files`; returns the commit.
fn working_tree_with(dir: &Path, files: &[(&str, &str)]) -> String {
    git_in(dir, &["init", "-q", "-b", "main"]);
    for (path, content) in files {
        let path = dir.join(path);
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, content).unwrap();
    }
    git_in(dir, &["add", "-A"]);
    git_in(dir, &["commit", "-q", "--allow-empty", "-m", "init"]);
    git_in(dir, &["rev-parse", "HEAD"])
}

#[test]
fn the_signing_identity_is_read_at_a_commit_of_a_working_tree() {
    let dir = tempfile::tempdir().unwrap();
    let head = working_tree_with(
        dir.path(),
        &[(
            "src-tauri/tauri.conf.json",
            r#"{"bundle":{"macOS":{"signingIdentity":"Developer ID Application: X (TEAM)"}}}"#,
        )],
    );
    // The working tree itself, whose git dir is `<path>/.git`, is what the
    // project resolution hands over as the object repository.
    assert_eq!(
        signing_identity_at(dir.path(), &head).unwrap(),
        "Developer ID Application: X (TEAM)"
    );
}

#[test]
fn an_absent_tauri_conf_names_the_commit() {
    let dir = tempfile::tempdir().unwrap();
    let head = working_tree_with(dir.path(), &[("README.md", "hi")]);
    signing_identity_at(dir.path(), &head).unwrap_err();
}

const REPO_TAURI_CONF: &str = include_str!(concat!(
    env!("CARGO_MANIFEST_DIR"),
    "/../../tauri.conf.json"
));

#[test]
fn the_repo_tauri_conf_is_recognised_as_building_cairn() {
    assert!(builds_cairn(REPO_TAURI_CONF));

    let mut other: Value = serde_json::from_str(REPO_TAURI_CONF).unwrap();
    other["identifier"] = json!("com.example.other");
    assert!(!builds_cairn(&other.to_string()));

    assert!(!builds_cairn("not json {"));
}

#[tokio::test]
async fn a_runner_outside_an_installed_bundle_cannot_offer_rebuilds() {
    let f = fixture().await;
    let mut host = f.consumer.host.clone();
    host.app = None;
    let consumer = RebuildConsumer::new(host, f.launchd.clone(), Arc::new(FixedSource));
    consumer.availability(&f.orch).await.unwrap_err();
}

/// A stock install has no project, no checkout and no toolchain: an update
/// install that reached for any of them would fail there, so here it fails
/// the test.
struct NoSource;

#[async_trait]
impl SourceStore for NoSource {
    async fn resolve(&self, _: &Orchestrator) -> Result<Source, String> {
        panic!("an update install never resolves a source project")
    }
    async fn resolve_commit(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
    ) -> Result<String, CommitRefusal> {
        panic!("an update install never resolves a commit")
    }
    async fn contains(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
        _: &str,
    ) -> Result<bool, String> {
        panic!("an update install never reads history")
    }
    async fn commits_since(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
    ) -> Result<CommitsSince, String> {
        panic!("an update install never reads history")
    }
    async fn signing_identity(
        &self,
        _: &Orchestrator,
        _: &Source,
        _: &str,
    ) -> Result<String, String> {
        panic!("an update install never reads a checkout's signing identity")
    }
    async fn object_repository(&self, _: &Orchestrator, _: &Source) -> Result<PathBuf, String> {
        panic!("an update install never names a repository")
    }
}

/// A stock install: no project seeded, no repository, and the default
/// adopter, which finds no colocated executor in a test orchestrator.
async fn stock_fixture(state: ActorState) -> Fixture {
    let root = tempfile::tempdir().unwrap().keep();
    let orch = orchestrator(&root).await;
    let launchd = FakeLaunchd::new(state);
    let consumer = Arc::new(RebuildConsumer::new(
        host(&root),
        launchd.clone(),
        Arc::new(NoSource),
    ));
    Fixture {
        orch,
        root,
        launchd,
        consumer,
    }
}

fn incoming(f: &Fixture, name: &str) -> PathBuf {
    let incoming = f.host().rebuilds.join(INCOMING);
    create_private_dir(&f.host().rebuilds).unwrap();
    create_private_dir(&incoming).unwrap();
    let payload = incoming.join(name);
    write_private(&payload, b"verified bundle", 0o600).unwrap();
    payload
}

fn migration(version: &str) -> MigrationRef {
    MigrationRef {
        version: version.into(),
        name: format!("change_{version}"),
    }
}

fn install(payload: PathBuf) -> UpdateInstall {
    UpdateInstall {
        payload,
        version: "0.14.1-dev.7".into(),
        channel: "dev".into(),
        migrations: Some(vec![migration("9001")]),
        shown_pending: vec![migration("9001")],
    }
}

#[tokio::test]
async fn a_stock_install_stages_an_install_mode_actor_and_settles_without_a_request() {
    let f = stock_fixture(ActorState::Absent).await;
    assert!(f.consumer.adopter.generation(&f.orch).is_none());
    // Everything already applied predates the install.
    f.orch
        .db
        .local
        .execute("UPDATE cairn_schema_migrations SET applied_at = 0", ())
        .await
        .unwrap();
    let payload = incoming(&f, "cairn.app.tar.gz");
    let id = f
        .consumer
        .launch_update(&f.orch, install(payload.clone()))
        .await
        .unwrap();
    assert!(!payload.exists(), "the payload moves into the install");
    let dir = f.host().rebuilds.join(&id);
    assert!(dir.join(UPDATE_PAYLOAD).is_file());
    let spec: Value =
        serde_json::from_str(&fs::read_to_string(dir.join("spec.json")).unwrap()).unwrap();
    assert_eq!(spec["mode"], "install");
    assert_eq!(spec["version"], "0.14.1-dev.7");
    assert_eq!(spec["payload"], json!(dir.join(UPDATE_PAYLOAD)));
    assert_eq!(spec["expectedMigrations"], json!([migration("9001")]));
    for absent in ["origin", "commit", "envFile", "checkoutTarget", "request"] {
        assert!(spec.get(absent).is_none(), "{absent} is a rebuild's");
    }
    assert_eq!(f.launchd.bootstraps(), 1);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    assert!(row.request_id.is_none() && row.attempt_id.is_none() && row.launch.is_none());
    assert_eq!(row.kind.as_deref(), Some("update"));
    assert!(row.bootstrap_requested());

    // The new runner applied the shown migration and one the prompt never named.
    for version in ["9001", "9002"] {
        f.orch
            .db
            .local
            .execute(
                "INSERT INTO cairn_schema_migrations(version,name,applied_at) VALUES (?1,?2,unixepoch())",
                (version.to_string(), format!("change_{version}")),
            )
            .await
            .unwrap();
    }
    f.append(
        &id,
        json!({"type":"phase","name":"unpack","state":"started"}),
    );
    assert_eq!(
        f.consumer.reconcile(&f.orch).await.unwrap(),
        0,
        "still acting"
    );
    f.append(
        &id,
        json!({"type":"phase","name":"unpack","state":"ended","outcome":"ok"}),
    );
    f.append(
        &id,
        json!({"type":"outcome","outcome":"done","summary":"installed"}),
    );
    f.launchd.exited(&staged_script(&f, &id));
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 1);
    let row = ledger::get(&f.orch.db.local, &id).await.unwrap().unwrap();
    let settled = row.update.as_ref().unwrap().settled.clone().unwrap();
    assert_eq!(settled.outcome, "done");
    assert_eq!(settled.last_phase.as_deref(), Some("unpack"));
    assert_eq!(row.unshown_migrations, Some(vec![migration("9002")]));
    assert!(row.consumer_report.is_none(), "no request to report to");
    assert_eq!(f.launchd.bootouts(), 1, "the settled actor is booted out");
    assert_eq!(f.consumer.reconcile(&f.orch).await.unwrap(), 0);
    let last = crate::updates::last_update_install(&f.orch)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(last.id, id);
    assert_eq!(last.outcome.as_deref(), Some("done"));
}

#[tokio::test]
async fn an_update_payload_outside_incoming_or_through_a_symlink_is_refused() {
    let f = stock_fixture(ActorState::Absent).await;
    let real = incoming(&f, "cairn.app.tar.gz");
    let elsewhere = f.root.join("cairn.app.tar.gz");
    write_private(&elsewhere, b"bundle", 0o600).unwrap();
    let link = real.with_file_name("link.app.tar.gz");
    std::os::unix::fs::symlink(&elsewhere, &link).unwrap();
    let shared = real.with_file_name("shared.app.tar.gz");
    write_private(&shared, b"bundle", 0o644).unwrap();
    for payload in [elsewhere, link, shared] {
        let refusal = f
            .consumer
            .launch_update(&f.orch, install(payload.clone()))
            .await
            .unwrap_err();
        assert!(
            refusal.contains("refused"),
            "{}: {refusal}",
            payload.display()
        );
    }
    assert_eq!(f.launchd.bootstraps(), 0);
    assert!(ledger::latest_update(&f.orch.db.local)
        .await
        .unwrap()
        .is_none());
}

#[tokio::test]
async fn an_update_is_refused_while_the_label_is_loaded_and_the_refusal_settles() {
    let f = stock_fixture(ActorState::Running).await;
    let payload = incoming(&f, "cairn.app.tar.gz");
    let refusal = f
        .consumer
        .launch_update(&f.orch, install(payload))
        .await
        .unwrap_err();
    assert!(refusal.contains("already loaded"), "{refusal}");
    assert_eq!(f.launchd.bootstraps(), 0);
    let row = ledger::latest_update(&f.orch.db.local)
        .await
        .unwrap()
        .unwrap();
    let settled = row.update.unwrap().settled.unwrap();
    assert_eq!(settled.outcome, "failed");
    assert!(settled.summary.unwrap().contains("already loaded"));
}

#[tokio::test]
async fn an_update_without_an_installed_bundle_or_a_valid_version_is_refused() {
    let f = stock_fixture(ActorState::Absent).await;
    let mut stable_prerelease = install(incoming(&f, "a.app.tar.gz"));
    stable_prerelease.channel = "stable".into();
    assert!(f
        .consumer
        .launch_update(&f.orch, stable_prerelease)
        .await
        .is_err());
    let mut host = f.consumer.host.clone();
    host.app = None;
    let consumer = RebuildConsumer::new(host, f.launchd.clone(), Arc::new(NoSource));
    let refusal = consumer
        .launch_update(&f.orch, install(incoming(&f, "b.app.tar.gz")))
        .await
        .unwrap_err();
    assert!(
        refusal.contains("not running from an installed Cairn.app"),
        "{refusal}"
    );
    assert_eq!(f.launchd.bootstraps(), 0);
}

/// A colocated executor that answers every adoption and release, and records
/// what it was told and what the release taught. It reports a key adopted
/// only on the link that adopted it: a new generation is an executor that
/// holds nothing yet.
#[derive(Default)]
struct FakeAdopter {
    generation: Mutex<Option<u64>>,
    changes: Mutex<Vec<(u64, ProcessTreeAdoptionChange)>>,
    observed: Mutex<Vec<(String, bool)>>,
    adopted: Mutex<Vec<(u64, String)>>,
    /// The profile identities a learned reservation was asked for.
    reserved: Mutex<Vec<String>>,
    /// While set, an adopt goes unanswered (an unknown outcome); `true`
    /// when the executor took it anyway, as one whose answer timed out does.
    unanswered: Mutex<Option<bool>>,
}

impl FakeAdopter {
    fn on_link(generation: u64) -> Arc<Self> {
        let adopter = Self::default();
        *adopter.generation.lock().unwrap() = Some(generation);
        Arc::new(adopter)
    }
    fn told(&self) -> Vec<String> {
        self.changes
            .lock()
            .unwrap()
            .iter()
            .map(|(generation, change)| match change {
                ProcessTreeAdoptionChange::Adopt { adoption } => {
                    format!("adopt {} on {generation}", adoption.key)
                }
                ProcessTreeAdoptionChange::Release { key } => {
                    format!("release {key} on {generation}")
                }
            })
            .collect()
    }
    /// The latest adoption this executor was asked for.
    fn last_adoption(&self) -> ProcessTreeAdoption {
        self.changes
            .lock()
            .unwrap()
            .iter()
            .rev()
            .find_map(|(_, change)| match change {
                ProcessTreeAdoptionChange::Adopt { adoption } => Some((**adoption).clone()),
                ProcessTreeAdoptionChange::Release { .. } => None,
            })
            .expect("an adoption was asked for")
    }
}

#[async_trait]
impl TreeAdopter for FakeAdopter {
    fn generation(&self, _: &Orchestrator) -> Option<u64> {
        *self.generation.lock().unwrap()
    }
    fn adopted_keys(&self, _: &Orchestrator) -> Vec<String> {
        let generation = *self.generation.lock().unwrap();
        self.adopted
            .lock()
            .unwrap()
            .iter()
            .filter(|(on, _)| Some(*on) == generation)
            .map(|(_, key)| key.clone())
            .collect()
    }
    async fn reservation(
        &self,
        _: &Orchestrator,
        identity: &CommandResourceIdentity,
    ) -> Option<ResourceReservation> {
        self.reserved.lock().unwrap().push(identity.key.clone());
        Some(ResourceReservation {
            memory_bytes: 14 << 30,
            concurrency_units: 0,
            ..ResourceReservation::default()
        })
    }
    async fn change(
        &self,
        _: &Orchestrator,
        generation: u64,
        change: ProcessTreeAdoptionChange,
    ) -> Result<ProcessTreeAdoptionOutcome, String> {
        if let ProcessTreeAdoptionChange::Adopt { adoption } = &change {
            if let Some(took) = *self.unanswered.lock().unwrap() {
                if took {
                    self.adopted
                        .lock()
                        .unwrap()
                        .push((generation, adoption.key.clone()));
                }
                self.changes.lock().unwrap().push((generation, change));
                return Err("the adoption's answer timed out".into());
            }
        }
        {
            let mut adopted = self.adopted.lock().unwrap();
            match &change {
                ProcessTreeAdoptionChange::Adopt { adoption } => {
                    adopted.push((generation, adoption.key.clone()))
                }
                ProcessTreeAdoptionChange::Release { key } => {
                    adopted.retain(|(_, held)| held != key)
                }
            }
        }
        let outcome = match &change {
            ProcessTreeAdoptionChange::Adopt { .. } => ProcessTreeAdoptionOutcome::Adopted {
                leader_start: "1:0".into(),
            },
            ProcessTreeAdoptionChange::Release { .. } => ProcessTreeAdoptionOutcome::Released {
                measured: Some(AdoptedTreeMeasurement {
                    started_at_unix_ms: 1,
                    finished_at_unix_ms: 2,
                    duration_ms: 1,
                    peak_rss_bytes: Some(12 << 30),
                    peak_process: None,
                    measurement_quality:
                        cairn_common::executor_protocol::ExecutionMeasurementQuality {
                            duration:
                                cairn_common::executor_protocol::MeasurementQuality::Approximate,
                            memory: cairn_common::executor_protocol::MeasurementQuality::Sampled,
                            disk: cairn_common::executor_protocol::MeasurementQuality::Unavailable,
                            memory_platform: None,
                            disk_boundary: "unavailable-outside-a-cell".into(),
                        },
                }),
            },
        };
        self.changes.lock().unwrap().push((generation, change));
        Ok(outcome)
    }
    async fn observe(
        &self,
        _: &Orchestrator,
        identity: &CommandResourceIdentity,
        _: &AdoptedTreeMeasurement,
        succeeded: bool,
    ) {
        self.observed
            .lock()
            .unwrap()
            .push((identity.key.clone(), succeeded));
    }
}

fn running_actor(pid: u32) -> ActorJob {
    ActorJob {
        state: ActorState::Running,
        pid: Some(pid),
        program: None,
        arguments: vec![],
        last_exit: None,
    }
}

/// A launched attempt's ledger row whose phases are `phases`, each
/// `(name, ended)`.
fn row_in(phases: &[(&str, bool)], outcome: Option<&str>) -> RebuildRecord {
    serde_json::from_value(json!({
        "id": "req-attempt",
        "status": outcome.unwrap_or("acting"),
        "outcome": outcome,
        "requests": [], "requesters": [], "waiting": [], "facts": {}, "events": [], "faults": [],
        "phases": phases.iter().map(|(name, ended)| json!({
            "name": name,
            "started": "2026-11-11T20:00:00Z",
            "ended": ended.then_some("2026-11-11T20:10:00Z"),
            "outcome": ended.then_some("ok"),
        })).collect::<Vec<_>>(),
        "launch": {
            "request_ids": ["request"], "attempt_id": "attempt", "authorization_event_id": "event",
            "kind": "rebuild", "target": null, "commit": commit('b'), "facts_version": 1,
            "recorded_at": 1, "bootstrap_requested_at": 1,
        },
    }))
    .unwrap()
}

/// Every phase the ledger accepts, including retired phases from older actors,
/// is counted while it is the attempt's open phase. Only the
/// two cargo phases are compile work; this list is spelled out so the cargo
/// set cannot grow without this test changing.
#[test]
fn every_phase_the_ledger_accepts_is_adopted_while_open_and_only_cargo_compiles() {
    for (cargo, _) in CARGO_PHASES {
        assert!(
            super::super::REBUILD_PHASES.contains(&cargo),
            "cargo phase {cargo} must be one the ledger accepts"
        );
    }
    for &phase in super::super::REBUILD_PHASES
        .iter()
        .chain(super::super::RETIRED_REBUILD_PHASES)
    {
        let desired = desired_adoption(
            &running_actor(7),
            &[row_in(&[("free-space", true), (phase, false)], None)],
        )
        .unwrap_or_else(|| panic!("{phase}, open, is adopted"));
        let cargo = matches!(phase, "build" | "voice-engine");
        assert_eq!(desired.key, format!("rebuild:attempt:{phase}"));
        assert_eq!(desired.attempt_id, "attempt");
        assert_eq!(desired.leader_pid, 7);
        assert_eq!(desired.phase.name, phase);
        assert_eq!(desired.phase.cargo, cargo, "{phase}");
        let class = desired.phase.class();
        assert_eq!(
            class,
            if cargo {
                CellCommandClass::ReleaseBuild
            } else {
                CellCommandClass::Other
            },
            "{phase}"
        );
        assert_eq!(class.is_compile_class(), cargo, "{phase}");
        assert_eq!(class.compiles_rust(), cargo, "{phase}");
        if !cargo {
            assert_eq!(desired.phase.command, format!("rebuild: {phase}"));
        }
    }
    assert_eq!(
        RebuildPhase::named("build").command,
        "rebuild build: bun run tauri build --bundles app"
    );
}

/// Only a Running label with a pid, a launched attempt with no outcome and a
/// phase still open is counted, whichever phase it is.
#[test]
fn nothing_is_adopted_without_a_running_actor_an_open_phase_and_no_outcome() {
    let adopted = |job: &ActorJob, row: RebuildRecord| desired_adoption(job, &[row]);
    for phase in ["fetch", "build", "install", "voice-engine", "rollback"] {
        let open = || row_in(&[("free-space", true), (phase, false)], None);
        assert!(adopted(&running_actor(7), open()).is_some(), "{phase}");
        for ended in [
            &[(phase, true)][..],
            &[("free-space", true), (phase, true)][..],
        ] {
            assert_eq!(
                adopted(&running_actor(7), row_in(ended, None)),
                None,
                "{phase}: ended-only {ended:?}"
            );
        }
        for outcome in ["failed", "done", "rolled_back", "cancelled"] {
            assert_eq!(
                adopted(&running_actor(7), row_in(&[(phase, false)], Some(outcome))),
                None,
                "{phase}: an attempt with outcome {outcome} is over"
            );
        }
        for state in [ActorState::Unknown, ActorState::Exited, ActorState::Absent] {
            let job = ActorJob {
                state,
                ..running_actor(7)
            };
            assert_eq!(adopted(&job, open()), None, "{phase}: {state:?}");
        }
        let pidless = ActorJob {
            pid: None,
            ..running_actor(7)
        };
        assert_eq!(adopted(&pidless, open()), None, "{phase}: pidless");
    }
    let mut unlaunched = row_in(&[("fetch", false)], None);
    unlaunched.launch = None;
    assert_eq!(adopted(&running_actor(7), unlaunched), None);
}

async fn adopting_fixture(adopter: Arc<FakeAdopter>) -> Fixture {
    let root = tempfile::tempdir().unwrap().keep();
    let orch = orchestrator(&root).await;
    seed(&orch).await;
    let launchd = FakeLaunchd::new(ActorState::Absent);
    let consumer = Arc::new(
        RebuildConsumer::new(host(&root), launchd.clone(), Arc::new(FixedSource))
            .with_adopter(adopter, ADOPT_RETRY_MS),
    );
    orch.operator_requests.register(consumer.clone()).unwrap();
    Fixture {
        orch,
        root,
        launchd,
        consumer,
    }
}

/// End `from` with `outcome` and open `to` in attempt `id`'s journal.
fn advance(f: &Fixture, id: &str, from: Option<(&str, &str)>, to: &str) {
    if let Some((from, outcome)) = from {
        f.append(
            id,
            json!({"type":"phase","name":from,"state":"ended","outcome":outcome}),
        );
    }
    f.append(id, json!({"type":"phase","name":to,"state":"started"}));
}

/// Twice, so a second pass proves the first said everything once.
async fn reconcile_twice(f: &Fixture) {
    f.consumer.reconcile(&f.orch).await.unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
}

/// A general phase is visible and nothing more: not compile-class, no
/// reservation, no profile identity.
fn assert_general(adoption: &ProcessTreeAdoption, phase: &str) {
    assert_eq!(adoption.command_class, CellCommandClass::Other, "{phase}");
    assert_eq!(adoption.command, format!("rebuild: {phase}"));
    assert_eq!(
        adoption.resource_reservation,
        ResourceReservation {
            concurrency_units: 0,
            ..ResourceReservation::default()
        },
        "{phase}"
    );
    assert_eq!(adoption.command_resource_identity, None, "{phase}");
}

/// A cargo phase is a release build priced by the learned profile.
fn assert_cargo(adoption: &ProcessTreeAdoption, phase: &str) {
    assert_eq!(
        adoption.command_class,
        CellCommandClass::ReleaseBuild,
        "{phase}"
    );
    assert!(adoption.command.starts_with(&format!("rebuild {phase}: ")));
    assert_eq!(adoption.resource_reservation.memory_bytes, 14 << 30);
    assert_eq!(adoption.resource_reservation.concurrency_units, 0);
    assert_eq!(
        adoption.command_resource_identity,
        Some(release_build_identity())
    );
}

/// The reconciler tells the colocated executor once per phase, cargo or not,
/// releasing the last phase's key before adopting the next, and again on a
/// new link for the current phase only. Only cargo phases ask for the learned
/// reservation, carry the profile identity, and teach it on release, as a
/// success only when the phase reported ok.
#[tokio::test]
async fn the_reconciler_follows_every_phase_and_only_cargo_phases_are_release_builds() {
    let adopter = FakeAdopter::on_link(1);
    let f = adopting_fixture(adopter.clone()).await;
    let (_, id) = launched(&f).await;
    let attempt = id.strip_prefix("req-").unwrap().to_string();
    let key = |phase: &str| format!("rebuild:{attempt}:{phase}");
    let identity = format!("{ACTOR_LABEL}:release-build");
    *f.launchd.job.lock().unwrap() = running_actor(4242);
    let reconcile_twice = || reconcile_twice(&f);

    advance(&f, &id, None, "fetch");
    reconcile_twice().await;
    assert_eq!(adopter.told(), vec![format!("adopt {} on 1", key("fetch"))]);
    let fetch = adopter.last_adoption();
    assert_general(&fetch, "fetch");
    assert_eq!(fetch.leader_pid, 4242);
    assert_eq!(fetch.label, ACTOR_LABEL);
    assert!(adopter.reserved.lock().unwrap().is_empty());

    advance(&f, &id, Some(("fetch", "ok")), "build");
    reconcile_twice().await;
    assert_eq!(
        adopter.told()[1..],
        [
            format!("release {} on 1", key("fetch")),
            format!("adopt {} on 1", key("build")),
        ]
    );
    assert_cargo(&adopter.last_adoption(), "build");
    assert_eq!(*adopter.reserved.lock().unwrap(), vec![identity.clone()]);
    assert!(
        adopter.observed.lock().unwrap().is_empty(),
        "fetch teaches nothing"
    );

    advance(&f, &id, Some(("build", "ok")), "signature");
    reconcile_twice().await;
    assert_eq!(
        adopter.told()[3..],
        [
            format!("release {} on 1", key("build")),
            format!("adopt {} on 1", key("signature")),
        ]
    );
    assert_general(&adopter.last_adoption(), "signature");
    assert_eq!(
        *adopter.observed.lock().unwrap(),
        vec![(identity.clone(), true)]
    );

    // The colocated executor reattached: only the current phase is told again.
    *adopter.generation.lock().unwrap() = Some(2);
    reconcile_twice().await;
    assert_eq!(
        adopter.told()[5..],
        [format!("adopt {} on 2", key("signature"))]
    );
    assert_general(&adopter.last_adoption(), "signature");

    advance(&f, &id, Some(("signature", "ok")), "voice-engine");
    reconcile_twice().await;
    assert_eq!(
        adopter.told()[6..],
        [
            format!("release {} on 2", key("signature")),
            format!("adopt {} on 2", key("voice-engine")),
        ]
    );
    assert_cargo(&adopter.last_adoption(), "voice-engine");
    assert_eq!(adopter.reserved.lock().unwrap().len(), 2);

    advance(&f, &id, Some(("voice-engine", "failed")), "rollback");
    reconcile_twice().await;
    assert_eq!(
        adopter.told()[8..],
        [
            format!("release {} on 2", key("voice-engine")),
            format!("adopt {} on 2", key("rollback")),
        ]
    );
    assert_general(&adopter.last_adoption(), "rollback");

    // The actor exits with rollback still open.
    f.launchd.exited(&staged_script(&f, &id));
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told().last().unwrap(),
        &format!("release {} on 2", key("rollback"))
    );
    assert_eq!(
        *adopter.observed.lock().unwrap(),
        vec![(identity.clone(), true), (identity, false)],
        "the ok build teaches as a success, the failed voice engine as a failure, \
         and no general phase teaches at all"
    );
    assert_eq!(
        adopter.reserved.lock().unwrap().len(),
        2,
        "only cargo asks for a reservation"
    );
    let told = adopter.told().len();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(adopter.told().len(), told, "nothing more to say");
}

/// An adopt whose answer is lost is asked again only after its backoff or on
/// a new link, once; if the executor took it anyway, its own report names the
/// key, and that key is released when the phase advances, before the next.
#[tokio::test]
async fn an_adoption_whose_answer_was_lost_is_retried_once_and_released_when_its_phase_ends() {
    let adopter = FakeAdopter::on_link(1);
    let f = adopting_fixture(adopter.clone()).await;
    let (_, id) = launched(&f).await;
    let attempt = id.strip_prefix("req-").unwrap().to_string();
    let key = |phase: &str| format!("rebuild:{attempt}:{phase}");
    *f.launchd.job.lock().unwrap() = running_actor(4242);

    // Refused or unreachable: nothing held, asked again only once paced.
    *adopter.unanswered.lock().unwrap() = Some(false);
    advance(&f, &id, None, "preflight");
    f.consumer.reconcile(&f.orch).await.unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told(),
        vec![format!("adopt {} on 1", key("preflight"))]
    );
    *adopter.generation.lock().unwrap() = Some(2);
    f.consumer.reconcile(&f.orch).await.unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told()[1..],
        [format!("adopt {} on 2", key("preflight"))],
        "a new link is asked at once, and once"
    );

    // The answer times out but the executor took it: its report settles it.
    // What was asked and never confirmed is released as its phase ends.
    *adopter.unanswered.lock().unwrap() = Some(true);
    advance(&f, &id, Some(("preflight", "ok")), "dependencies");
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told()[2..],
        [
            format!("release {} on 2", key("preflight")),
            format!("adopt {} on 2", key("dependencies")),
        ]
    );
    *adopter.unanswered.lock().unwrap() = None;
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(adopter.told().len(), 4, "reported held, so not asked again");

    advance(&f, &id, Some(("dependencies", "ok")), "build");
    f.consumer.reconcile(&f.orch).await.unwrap();
    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told()[4..],
        [
            format!("release {} on 2", key("dependencies")),
            format!("adopt {} on 2", key("build")),
        ],
        "the old key is released exactly once, before the next is adopted"
    );
    assert!(adopter.observed.lock().unwrap().is_empty());
}

/// After a runner restart nothing in memory remembers what was asked: the
/// executor's report names the keys, and each key's own phase decides
/// whether its release teaches the release-build profile.
#[tokio::test]
async fn keys_recovered_after_a_restart_learn_by_their_own_phase() {
    let adopter = FakeAdopter::on_link(3);
    let f = adopting_fixture(adopter.clone()).await;
    let (_, id) = launched(&f).await;
    let attempt = id.strip_prefix("req-").unwrap().to_string();
    let key = |phase: &str| format!("rebuild:{attempt}:{phase}");
    *f.launchd.job.lock().unwrap() = running_actor(4242);
    advance(&f, &id, None, "build");
    advance(&f, &id, Some(("build", "ok")), "signature");
    advance(&f, &id, Some(("signature", "ok")), "install");
    adopter
        .adopted
        .lock()
        .unwrap()
        .extend([(3, key("build")), (3, key("signature"))]);

    f.consumer.reconcile(&f.orch).await.unwrap();
    assert_eq!(
        adopter.told(),
        vec![
            format!("release {} on 3", key("build")),
            format!("release {} on 3", key("signature")),
            format!("adopt {} on 3", key("install")),
        ]
    );
    assert_eq!(
        *adopter.observed.lock().unwrap(),
        vec![(format!("{ACTOR_LABEL}:release-build"), true)],
        "the recovered build teaches; the recovered signature does not"
    );
    assert_general(&adopter.last_adoption(), "install");
}
