use super::*;
use crate::fleet::ColocatedFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::CoreFleetExt2 as _;
use crate::fleet::DispatchFleetExt as _;
use crate::fleet::OperatorActFleetExt as _;
#[cfg(any(test, feature = "test-utils"))]
use crate::fleet::TestingFleetExt as _;
#[cfg(test)]
use crate::fleet::TestsFleetInternal as _;
use crate::orchestrator::OrchestratorBuilder;
use crate::runs::branch::CommitRefusal;
use async_trait::async_trait;
use cairn_common::identity::{
    Address, AppearanceEvidence, CredentialRef, VerificationMethod, VerificationRecord,
    VerificationStatus, VerificationStrength,
};
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};
use registry::ExecutorTarget;
use std::sync::Mutex;

fn commit(letter: char) -> String {
    letter.to_string().repeat(40)
}

const PRINTED: &str = "93c7ec699fc2";
fn printed_commit() -> String {
    format!("{PRINTED}{}", "d".repeat(28))
}
fn shared(digit: char) -> String {
    format!("abcdef{}", digit.to_string().repeat(34))
}
fn history() -> [String; 4] {
    [commit('a'), printed_commit(), commit('b'), commit('c')]
}

struct TestConsumer {
    kind: RequestKind,
    facts: Mutex<ActorFacts>,
    contexts: Mutex<Vec<AcceptedRequestContext>>,
    dispatch_error: Mutex<Option<String>>,
    facts_error: Mutex<Option<String>>,
}
impl TestConsumer {
    fn new(kind: RequestKind) -> Arc<Self> {
        Arc::new(Self {
            kind,
            facts: Mutex::new(ActorFacts {
                upstream_contribution: None,
                upstream_contribution_open: None,
                document: json!({"source":"test-only physical evidence"}),
                running_version: Some("1.2.3".into()),
                main_commit: Some(commit('b')),
                candidate_commit: Some(commit('b')),
                base_commit: Some(commit('b')),
                policy_project_id: Some("project".into()),
                drain: (kind == RequestKind::LiftDrain).then(|| DrainAcceptance {
                    executor_id: "machine".into(),
                    drain_key: cairn_config::fleet::FleetConfig::drain_key("machine").to_string(),
                    owner: "operator".into(),
                    generation: 7,
                    machine_revision: 9,
                }),
                fenced_command: None,
            }),
            contexts: Mutex::new(Vec::new()),
            dispatch_error: Mutex::new(None),
            facts_error: Mutex::new(None),
        })
    }
    fn context(&self) -> AcceptedRequestContext {
        let contexts = self.contexts.lock().unwrap();
        let c = contexts
            .last()
            .expect("dispatch must receive a checked context");
        AcceptedRequestContext {
            event_id: c.event_id.clone(),
            claim_id: c.claim_id.clone(),
            acceptance: c.acceptance.clone(),
            adapter: c.adapter.clone(),
        }
    }
}

#[async_trait]
impl RequestConsumer for TestConsumer {
    fn kind(&self) -> &'static str {
        self.kind.as_str()
    }
    fn actor(&self) -> &'static str {
        registry::definition(self.kind()).unwrap().actor
    }
    async fn availability(&self, _: &Orchestrator) -> Result<(), String> {
        Ok(())
    }
    async fn facts(
        &self,
        _: &Orchestrator,
        _: Option<&str>,
        _: Option<&str>,
    ) -> Result<ActorFacts, String> {
        if let Some(why) = self.facts_error.lock().unwrap().clone() {
            return Err(why);
        }
        Ok(self.facts.lock().unwrap().clone())
    }
    async fn validate_snapshot(
        &self,
        _: &Orchestrator,
        a: &RequestAcceptance,
    ) -> Result<(), String> {
        if a.kind != self.kind || a.actor_id != self.actor() {
            return Err("wrong physical actor/kind".into());
        }
        if a.kind == RequestKind::LiftDrain && a.drain != self.facts.lock().unwrap().drain {
            return Err("drain generation changed".into());
        }
        Ok(())
    }
    async fn contains_commits(
        &self,
        _: &Orchestrator,
        candidate: &str,
        required: &[String],
    ) -> Result<(), String> {
        let history = history();
        let tip = history
            .iter()
            .position(|c| c == candidate)
            .ok_or("unknown candidate")?;
        for required in required {
            if !history[..=tip].contains(required) {
                return Err(format!("uncovered commit {required}"));
            }
        }
        Ok(())
    }
    async fn resolve_commit(
        &self,
        _: &Orchestrator,
        revision: &str,
    ) -> Result<String, CommitRefusal> {
        if revision == "main" {
            return Ok(self.facts.lock().unwrap().main_commit.clone().unwrap());
        }
        let matching: Vec<String> = history()
            .into_iter()
            .chain([shared('0'), shared('1')])
            .filter(|id| id.starts_with(revision))
            .collect();
        match matching.as_slice() {
            [] => Err(CommitRefusal::Unresolvable(format!(
                "Could not resolve branch ref '{revision}' to a commit"
            ))),
            [one] => Ok(one.clone()),
            many => Err(CommitRefusal::Ambiguous {
                candidates: many
                    .iter()
                    .map(|id| (id.clone(), format!("subject {}", &id[..7])))
                    .collect(),
                total: many.len(),
            }),
        }
    }
    async fn executor_target(&self, _: &Orchestrator, uri: &str) -> Result<ExecutorTarget, String> {
        if uri != "cairn://executors/machine" {
            return Err("unknown executor".into());
        }
        Ok(ExecutorTarget {
            uri: uri.into(),
            executor_id: "machine".into(),
            drain_key: cairn_config::fleet::FleetConfig::drain_key("machine").to_string(),
        })
    }
    async fn verify_report(
        &self,
        _: &Orchestrator,
        _: &AcceptedRequestContext,
        report: ConsumerReport,
    ) -> Result<ConsumerReport, String> {
        if report.document.get("verified") != Some(&json!(true)) {
            return Err("decisive physical verification is missing".into());
        }
        Ok(report)
    }
    async fn dispatch(
        &self,
        orch: &Orchestrator,
        context: &AcceptedRequestContext,
    ) -> Result<(), String> {
        context.recheck(orch).await?;
        self.contexts.lock().unwrap().push(AcceptedRequestContext {
            event_id: context.event_id.clone(),
            claim_id: context.claim_id.clone(),
            acceptance: context.acceptance.clone(),
            adapter: context.adapter.clone(),
        });
        if let Some(error) = self.dispatch_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(())
    }
}

async fn sql(orch: &Orchestrator, statement: &str) {
    orch.db.local.execute(statement, ()).await.unwrap();
}
async fn fixture() -> Orchestrator {
    capturing_fixture().await.0
}
async fn capturing_fixture() -> (
    Orchestrator,
    Arc<cairn_core_base::services::testing::CapturingEmitter>,
) {
    capturing_fixture_with_model_tools(Arc::new(cairn_models::subscription::Unsubscribed), None)
        .await
}

async fn capturing_fixture_with_model_tools(
    subscriptions: Arc<dyn cairn_models::subscription::Subscriptions>,
    managed: Option<cairn_models::managed::ManagedTools>,
) -> (
    Orchestrator,
    Arc<cairn_core_base::services::testing::CapturingEmitter>,
) {
    let emitter = Arc::new(cairn_core_base::services::testing::CapturingEmitter::new());
    let root = tempfile::tempdir().unwrap().keep();
    let local = LocalDb::open_migrated_for_test(root.join("requests.db"))
        .await
        .unwrap();
    let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
    let mut builder = OrchestratorBuilder::new(
        Arc::new(DbState::new(Arc::new(local), search)),
        Arc::new(
            TestServicesBuilder::new()
                .with_emitter(emitter.clone())
                .build(),
        ),
        root,
        crate::surface_testing::surface_ports(),
    )
    .subscriptions(subscriptions);
    if let Some(managed) = managed {
        builder = builder.managed_tools(managed);
    }
    let orch = builder.build();
    for statement in [
        "INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('workspace','W',1,1)",
        "INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('project','workspace','P','project','/tmp/requests',1,1)",
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('thread','project','devops',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue','project',1,'Request','active','thread',1,1)",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution','recipe','issue','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job','execution','issue','project','Builder','running',1,1,'builder')",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('child','execution','issue','project','job','Child','running',1,1,'child')",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-job','project','thread','Thread','running',1,1,'thread')",
        "INSERT INTO jobs(id,project_id,agent_config_id,node_name,status,created_at,updated_at,uri_segment) VALUES('service-job','project','service','Service','running',1,1,'service')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run','project','issue','job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('child-run','project','issue','child','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('thread-run','project','thread-job','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('service-run','project','service-job','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }
    (orch, emitter)
}
fn callback(run: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(run.into()),
        ..Default::default()
    }
}
fn input(kind: RequestKind, target: Option<&str>, rationale: &str) -> FileOperatorRequest {
    FileOperatorRequest {
        kind,
        target: target.map(|target| serde_json::Value::String(target.into())),
        act: None,
        draft: None,
        rationale: rationale.into(),
        waiting: vec!["cairn://p/project/1".into()],
        requirements: Default::default(),
    }
}
fn register(orch: &Orchestrator, kind: RequestKind) -> Arc<TestConsumer> {
    let c = TestConsumer::new(kind);
    orch.operator_requests.register(c.clone()).unwrap();
    c
}
fn operator() -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let verification = VerificationRecord::new(
        VerificationMethod::DesktopCredential,
        VerificationStatus::Verified,
        None,
        None,
        None,
        Some(CredentialRef::new("desktop_operator_credential").unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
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
fn local_operator() -> (PrincipalRef, AppearanceSnapshot) {
    fenced_command_acceptance::device_owner(chrono::Utc::now().timestamp_millis())
}

fn accepted(outcome: Result<AcceptOutcome, String>) -> Result<OperatorRequest, String> {
    match outcome? {
        AcceptOutcome::Accepted { request } => Ok(request),
        AcceptOutcome::Changed { summary, .. } => Err(format!("changed: {summary}")),
    }
}
async fn accept_card(orch: &Orchestrator, r: &OperatorRequest) -> Result<OperatorRequest, String> {
    let (p, a) = local_operator();
    accepted(
        accept(
            orch,
            &r.id,
            r.revision,
            r.facts.as_ref().unwrap().version,
            &p,
            &a,
        )
        .await,
    )
}
async fn policy(orch: &Orchestrator, enabled: bool) {
    let value = if enabled {
        cairn_db::models::HumanBaseMergePolicy::enabled_v1("phone").encode()
    } else {
        cairn_db::models::HumanBaseMergePolicy::DISABLED_V1.encode()
    };
    orch.db
        .local
        .execute(
            "UPDATE projects SET human_base_merge_policy=?1 WHERE id='project'",
            (value,),
        )
        .await
        .unwrap();
}
fn report(outcome: RequestAttemptOutcome, verified: bool, settled: bool) -> ConsumerReport {
    ConsumerReport {
        outcome,
        document: json!({"verified":verified}),
        settled,
        built_commit: Some(commit('b')),
    }
}
#[tokio::test]
async fn a_request_carries_the_headline_written_about_it() {
    let orch = fixture().await;
    for statement in [
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('hl-writer','project','writer',1,1)",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('hl-job','project','hl-writer','Writer','running',1,1,'writer')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('hl-run','project','hl-job','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }
    register(&orch, RequestKind::Rebuild);
    let request = file_rebuild(&orch, "hl-run", "ship the fix").await;
    assert_eq!(request.requesters[0].origin_uri, "cairn://p/project/writer");
    let read = |id: String| {
        let orch = &orch;
        async move { get(orch, &id).await.unwrap().unwrap().headline }
    };
    assert_eq!(read(request.id.clone()).await, None);

    let store = crate::threads::testing::seed_record(&orch.db.local, "hl-writer").await;
    for (ts, line, link) in [
        ("2026-11-10T01:00:00Z", "Older word.", request.uri.as_str()),
        (
            "2026-11-10T02:00:00Z",
            "Rebuilding lands the drain fix.",
            request.uri.as_str(),
        ),
        ("2026-11-10T03:00:00Z", "Unrelated.", "cairn://p/project/99"),
    ] {
        store
            .execute(
                "INSERT INTO headlines(ts, line, ref, until) VALUES (?1, ?2, ?3, '2099-01-01T00:00:00Z')",
                cairn_db::turso::params![ts, line, link],
            )
            .await
            .unwrap();
    }
    let expected = Some(headlines::HeadlineAbout {
        line: "Rebuilding lands the drain fix.".into(),
        uri: "cairn://p/project/writer/db/headlines/2".into(),
    });
    assert_eq!(read(request.id.clone()).await, expected);
    let listed = list(&orch, RequestFilter::default(), None).await.unwrap();
    assert_eq!(listed[0].headline, expected);
}

async fn file_rebuild(orch: &Orchestrator, run: &str, rationale: &str) -> OperatorRequest {
    file(
        orch,
        &callback(run),
        input(RequestKind::Rebuild, None, rationale),
    )
    .await
    .unwrap()
    .request
}

#[tokio::test]
async fn lookup_accepts_numbered_and_storage_id_references() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let filed = file_rebuild(&orch, "run", "ship it").await;
    let segment = filed.uri.rsplit('/').next().unwrap();
    assert!(segment.parse::<i64>().is_ok());
    let by_number = get(&orch, segment).await.unwrap().unwrap();
    let by_id = get(&orch, &filed.id).await.unwrap().unwrap();
    assert_eq!(
        serde_json::to_value(&by_number).unwrap(),
        serde_json::to_value(&by_id).unwrap()
    );
    assert_eq!(by_number.id, filed.id);
    assert_eq!(refresh(&orch, segment).await.unwrap().unwrap().id, filed.id);
    assert_eq!(
        refresh(&orch, &filed.id).await.unwrap().unwrap().id,
        filed.id
    );
    assert!(get(&orch, "9223372036854775807").await.unwrap().is_none());
    assert!(get(&orch, "missing-request").await.unwrap().is_none());
    let current = get(&orch, segment).await.unwrap().unwrap();
    accept_card(&orch, &current).await.unwrap();
}

#[tokio::test]
async fn production_unavailable_refuses_filing_and_acceptance_without_authorizing() {
    let mut orch = fixture().await;
    for kind in [RequestKind::Rebuild, RequestKind::LiftDrain] {
        let e = file(&orch, &callback("run"), input(kind, Some("sm"), "need it"))
            .await
            .unwrap_err();
        assert!(
            e.contains(kind.as_str()) && e.contains("UNAVAILABLE"),
            "{e}"
        );
    }
    assert!(list(&orch, RequestFilter::default(), None)
        .await
        .unwrap()
        .is_empty());
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "persisted intent").await;
    orch.operator_requests = Arc::new(registry::RequestRegistry::default());
    let error = accept_card(&orch, &card).await.unwrap_err();
    assert!(
        error.contains("rebuild") && error.contains("UNAVAILABLE"),
        "{error}"
    );
    assert!(get(&orch, &card.id)
        .await
        .unwrap()
        .unwrap()
        .attempts
        .is_empty());
}

async fn home(orch: &Orchestrator, run: &str) -> String {
    cairn_core_base::run_context::lookup_home_uri_by_run_id(&orch.db.local, run)
        .await
        .unwrap()
}

#[tokio::test]
async fn origins_are_authenticated_and_the_outcome_wakes_the_filer_while_its_owner_is_told() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    for run in ["run", "child-run"] {
        let card = file_rebuild(&orch, run, run).await;
        let contribution = card.requesters.iter().find(|r| r.run_id == run).unwrap();
        assert_eq!(contribution.origin_uri, "cairn://p/project/1");
        assert_eq!(contribution.wake_destination, home(&orch, run).await);
        assert_ne!(contribution.wake_destination, contribution.origin_uri);
        assert_eq!(contribution.owner_uri, "cairn://p/project/devops");
        assert!(!contribution.answered_by_call);
        assert!(
            matches!(&contribution.principal, PrincipalRef::Agent { run_id: Some(id), .. } if id == run)
        );
    }
    let card = file_rebuild(&orch, "thread-run", "thread origin").await;
    let contribution = card
        .requesters
        .iter()
        .find(|r| r.run_id == "thread-run")
        .unwrap();
    assert_eq!(contribution.origin_uri, "cairn://p/project/devops");
    assert_eq!(contribution.wake_destination, contribution.origin_uri);
    assert_eq!(contribution.owner_uri, contribution.origin_uri);
    sql(
        &orch,
        "UPDATE issues SET parent_thread_id=NULL WHERE id='issue'",
    )
    .await;
    let card = file_rebuild(&orch, "run", "parentless origin").await;
    let contribution = card
        .requesters
        .iter()
        .find(|r| r.rationale == "parentless origin")
        .unwrap();
    assert_eq!(contribution.wake_destination, home(&orch, "run").await);
    assert_eq!(contribution.owner_uri, "cairn://p/project/1");
    assert!(origin(&orch, &CallbackRequest::default()).await.is_err());
    assert!(origin(&orch, &callback("missing-run")).await.is_err());
    assert!(origin(&orch, &callback("service-run")).await.is_err());
}

#[tokio::test]
async fn a_child_threads_request_is_owned_by_the_child() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let child = crate::threads::crud::create(
        &orch.db.local,
        cairn_db::models::CreateThread {
            project_id: "project".into(),
            name: Some("latency".into()),
            jurisdiction: Some("Latency metrics".into()),
            definition: None,
            model: None,
            parent_thread_id: Some("thread".into()),
        },
    )
    .await
    .unwrap();
    let session = crate::threads::ensure_thread_session(&orch.db.local, &child.id)
        .await
        .unwrap();
    sql(
        &orch,
        &format!(
            "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) \
             VALUES('latency-run','project','{session}','live',1,1,'resume')"
        ),
    )
    .await;
    let mut filing = input(RequestKind::Rebuild, None, "child origin");
    filing.waiting = vec![
        "cairn://p/project/devops/latency".into(),
        "cairn://p/project/devops".into(),
    ];
    let card = file(&orch, &callback("latency-run"), filing)
        .await
        .unwrap()
        .request;
    let contribution = card
        .requesters
        .iter()
        .find(|r| r.run_id == "latency-run")
        .unwrap();
    assert_eq!(contribution.origin_uri, "cairn://p/project/devops/latency");
    assert_eq!(contribution.wake_destination, contribution.origin_uri);
    assert_eq!(contribution.owner_uri, contribution.origin_uri);
}

#[tokio::test]
async fn a_joined_filing_says_it_joined_and_who_else_is_waiting() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let first = file(
        &orch,
        &callback("run"),
        input(RequestKind::Rebuild, None, "ship it"),
    )
    .await
    .unwrap();
    let (text, data) = wait::filed_reply(&first, &[]);
    assert!(
        text.starts_with(&format!("Filed {} (rebuild, open): ", first.request.uri)),
        "{text}"
    );
    assert!(
        text.contains(&format!(
            "Its outcome wakes {} when it settles",
            home(&orch, "run").await
        )),
        "{text}"
    );
    assert_eq!(data["joined"], false);

    let joined = file(
        &orch,
        &callback("thread-run"),
        input(RequestKind::Rebuild, None, "me too"),
    )
    .await
    .unwrap();
    assert_eq!(joined.request.id, first.request.id);
    let (text, data) = wait::filed_reply(&joined, &[]);
    assert!(
        text.starts_with(&format!(
            "Joined {} (rebuild, open), an existing request cairn://p/project/1 already waiting on: ",
            joined.request.uri
        )),
        "{text}"
    );
    assert_eq!(
        data,
        json!({
            "uri": joined.request.uri, "kind": "rebuild", "state": "open",
            "created": joined.request.created_at, "joined": true
        })
    );
}

#[tokio::test]
async fn a_withdrawal_says_whether_the_request_stays_open_or_is_withdrawn() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "ship it").await;
    file_rebuild(&orch, "thread-run", "me too").await;
    let uri = &card.uri;
    let keys = |data: &serde_json::Value| {
        let mut keys: Vec<String> = data.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        keys
    };
    let small = |text: &str, data: &serde_json::Value| {
        let serialized = json!({"summary": text, "data": data}).to_string();
        assert!(
            serialized.len() < 600,
            "{} bytes: {serialized}",
            serialized.len()
        );
    };

    let input = || WithdrawalInput::parse(&json!({"withdraw": true})).unwrap();
    let still_open = withdraw_with(&orch, &callback("thread-run"), &card.id, input())
        .await
        .unwrap();
    let (text, data) = wait::withdrawal_reply(&still_open, &[]);
    assert!(text.contains("The request is open."), "{text}");
    assert_eq!(
        keys(&data),
        ["created", "kind", "state", "uri", "withdrawals"]
    );
    assert_eq!(data["state"], "open");
    assert_eq!(data["withdrawals"][0]["origin"], "cairn://p/project/devops");
    small(&text, &data);

    let withdrawn = withdraw_with(&orch, &callback("run"), &card.id, input())
        .await
        .unwrap();
    let (text, data) = wait::withdrawal_reply(&withdrawn, &[]);
    assert!(text.contains("The request is withdrawn."), "{text}");
    assert_eq!(data["uri"].as_str(), Some(uri.as_str()));
    assert_eq!(data["state"], "withdrawn");
    assert_eq!(data["withdrawals"].as_array().unwrap().len(), 1);
    assert_eq!(data["withdrawals"][0]["origin"], "cairn://p/project/1");
    small(&text, &data);
}

#[tokio::test]
async fn rebuild_requirements_are_fixed_and_unlanded_commits_are_refused() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let first = file_rebuild(&orch, "run", "bare main").await;
    assert_eq!(first.requesters[0].requirements.commits, vec![commit('b')]);
    let mut ask = input(RequestKind::Rebuild, None, "unlanded");
    ask.requirements.commits = vec![commit('c')];
    let error = file(&orch, &callback("thread-run"), ask).await.unwrap_err();
    assert!(
        error.contains("unlanded") && error.contains(&commit('c')),
        "{error}"
    );
    consumer.facts.lock().unwrap().main_commit = Some(commit('c'));
    assert_eq!(
        get(&orch, &first.id).await.unwrap().unwrap().requesters[0]
            .requirements
            .commits,
        vec![commit('b')]
    );
}

#[tokio::test]
async fn a_printed_commit_id_is_stored_as_its_full_id_and_the_reply_says_so() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let parsed = wait::split_filing(&json!({
        "kind": "rebuild",
        "requirements": {"commits": [PRINTED]},
        "rationale": "make the merged fix live",
    }))
    .unwrap();
    let filed = file(&orch, &callback("run"), parsed.input).await.unwrap();
    let stored = get(&orch, &filed.request.id).await.unwrap().unwrap();
    assert_eq!(
        stored.requesters[0].requirements.commits,
        vec![printed_commit()]
    );
    let (text, _) = wait::filed_reply(&filed, &parsed.adjustments);
    assert!(
        text.contains(&format!(
            "Adjusted: `requirements.commits[0]` `{PRINTED}` \u{2192} `{}`",
            printed_commit()
        )),
        "{text}"
    );

    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let mut ask = input(RequestKind::Rebuild, None, "other forms");
    ask.requirements.commits = vec![PRINTED.to_uppercase(), "main".into(), commit('a')];
    let filed = file(&orch, &callback("run"), ask).await.unwrap();
    let stored = get(&orch, &filed.request.id).await.unwrap().unwrap();
    assert_eq!(
        stored.requesters[0].requirements.commits,
        vec![printed_commit(), commit('a'), commit('b')]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect::<Vec<_>>()
    );
    let entries: Vec<&str> = filed
        .adjustments
        .iter()
        .map(|adjustment| adjustment.location.as_str())
        .collect();
    assert_eq!(
        entries,
        ["requirements.commits[0]", "requirements.commits[1]"]
    );
}

#[tokio::test]
async fn a_rebuild_requirement_that_is_not_one_commit_on_main_is_refused_by_entry() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let refusal = |commits: Vec<String>| {
        let orch = &orch;
        async move {
            let mut ask = input(RequestKind::Rebuild, None, "refused");
            ask.requirements.commits = commits;
            file(orch, &callback("run"), ask).await.unwrap_err()
        }
    };

    let ambiguous = refusal(vec![commit('a'), "abcdef".into()]).await;
    for expected in [
        "`requirements.commits[1]` `abcdef`",
        "2 commits share",
        &shared('0')[..12],
        &shared('1')[..12],
        "\"subject abcdef0\"",
    ] {
        assert!(ambiguous.contains(expected), "{expected}: {ambiguous}");
    }

    let absent = refusal(vec!["deadbeefdead".into()]).await;
    assert!(
        absent.contains("`requirements.commits[0]` `deadbeefdead` names no commit"),
        "{absent}"
    );

    let unlanded = refusal(vec![commit('c')[..12].to_string()]).await;
    assert!(
        unlanded.contains(&format!(
            "`requirements.commits[0]` `{}`: commit {} exists but is not reachable on main",
            &commit('c')[..12],
            commit('c')
        )),
        "{unlanded}"
    );

    let too_many = refusal(vec![commit('a'); 101]).await;
    assert!(
        too_many.contains("names 101 commits; at most 100"),
        "{too_many}"
    );

    assert!(list(&orch, RequestFilter::default(), None)
        .await
        .unwrap()
        .is_empty());
}

#[tokio::test]
async fn main_advancing_republishes_the_candidate_and_an_old_card_answers_changed() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "request 64").await;
    let shown_version = shown.facts.as_ref().unwrap().version;
    {
        let mut f = consumer.facts.lock().unwrap();
        f.main_commit = Some(commit('c'));
        f.candidate_commit = Some(commit('c'));
    }
    let concerned =
        republish::concerned(&orch, &republish::FactsInput::ProjectMain("project".into())).await;
    assert_eq!(concerned, vec![shown.id.clone()]);
    republish::recompute(&orch, &shown.id).await;
    let current = store::get_request(&orch.db.local, &shown.id)
        .await
        .unwrap()
        .unwrap();
    let current_facts = current.facts.as_ref().unwrap();
    assert!(current_facts.version > shown_version);
    let republished: ActorFacts = serde_json::from_value(current_facts.document.clone()).unwrap();
    assert_eq!(republished.candidate_commit, Some(commit('c')));

    let (principal, appearance) = local_operator();
    let outcome = accept(
        &orch,
        &shown.id,
        shown.revision,
        shown_version,
        &principal,
        &appearance,
    )
    .await
    .unwrap();
    let AcceptOutcome::Changed {
        request,
        changes,
        summary,
    } = outcome
    else {
        panic!("an old candidate must be re-read, not built");
    };
    assert!(changes
        .iter()
        .any(|change| change.field == materiality::FactField::CandidateCommit));
    assert!(summary.contains(&commit('c')), "{summary}");
    assert!(!summary.contains("Some("), "{summary}");
    assert_eq!(
        request.facts.as_ref().unwrap().version,
        current_facts.version
    );
    assert_eq!(request.state, RequestState::Open);

    let accepted = accept_card(&orch, &request).await.unwrap();
    assert_eq!(
        accepted.attempts[0].acceptance.candidate_commit,
        Some(commit('c'))
    );
}

#[tokio::test]
async fn a_contained_join_is_rebound_and_the_record_names_the_requesters() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "first ask").await;
    let joined = file_rebuild(&orch, "thread-run", "second ask").await;
    assert_eq!(joined.id, shown.id);
    assert_ne!(joined.revision, shown.revision);
    let accepted = accept_card(&orch, &shown).await.unwrap();
    let bound = &accepted.attempts[0].acceptance;
    assert_eq!(
        bound.shown_facts_version,
        Some(shown.facts.as_ref().unwrap().version)
    );
    let requesters = bound
        .rebound
        .iter()
        .find(|change| change.field == materiality::FactField::Requesters)
        .expect("the join is recorded");
    for contribution in &joined.requesters {
        assert!(
            requesters.to.contains(&contribution.id),
            "{} names {}",
            requesters.to,
            contribution.id
        );
    }
}

#[tokio::test]
async fn a_join_with_contained_commits_is_accepted_and_an_unresolved_build_still_blocks() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "shown b").await;
    let accepted = accept_card(&orch, &shown).await.unwrap();
    assert_eq!(
        accepted.attempts[0].acceptance.candidate_commit,
        Some(commit('b'))
    );
    {
        let mut f = consumer.facts.lock().unwrap();
        f.main_commit = Some(commit('c'));
        f.candidate_commit = Some(commit('c'));
    }
    let successor = file_rebuild(&orch, "thread-run", "late ask").await;
    assert_ne!(successor.id, shown.id);
    let joined = file_rebuild(&orch, "run", "another successor ask").await;
    assert_eq!(joined.id, successor.id);
    assert_ne!(joined.revision, successor.revision);
    let error = accept_card(&orch, &successor).await.unwrap_err();
    assert!(error.contains("unresolved"), "{error}");
    let current = get(&orch, &joined.id).await.unwrap().unwrap();
    assert!(accept_card(&orch, &current)
        .await
        .unwrap_err()
        .contains("unresolved"));
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    consumer
        .context()
        .report(
            &orch,
            "complete-earlier",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    assert!(accept_card(&orch, &current).await.is_ok());
}

#[test]
fn no_acceptance_path_tells_the_operator_to_refresh_the_card() {
    let phrases = [
        ["refresh the", " card"].concat(),
        ["refresh", " before"].concat(),
    ];
    for (path, source) in [
        ("mod.rs", include_str!("mod.rs")),
        ("chain.rs", include_str!("chain.rs")),
        ("secret_slot/mod.rs", include_str!("secret_slot/mod.rs")),
        (
            "fenced_command/mod.rs",
            include_str!("fenced_command/mod.rs"),
        ),
        (
            "fenced_command/declared.rs",
            include_str!("fenced_command/declared.rs"),
        ),
        (
            "fleet/lift_drain.rs",
            include_str!("../fleet/lift_drain.rs"),
        ),
        (
            "rebuilds/consumer.rs",
            include_str!("../rebuilds/consumer.rs"),
        ),
    ] {
        let source = source.to_lowercase();
        for phrase in &phrases {
            assert!(
                !source.contains(phrase.as_str()),
                "{path} tells the operator to {phrase}"
            );
        }
    }
}

async fn file_machine_lift(orch: &Orchestrator) -> OperatorRequest {
    file(
        orch,
        &callback("run"),
        input(
            RequestKind::LiftDrain,
            Some("cairn://executors/machine"),
            "lift the drain",
        ),
    )
    .await
    .unwrap()
    .request
}

fn phone_operator() -> (PrincipalRef, AppearanceSnapshot) {
    let principal = PrincipalRef::Human {
        issuer: "approvals.cairn.computer".into(),
        subject: "operator".into(),
        organization: None,
    };
    let verification = VerificationRecord::new(
        VerificationMethod::SecureEnclaveUserPresence,
        VerificationStatus::Verified,
        Some("approvals.cairn.computer".into()),
        Some("enrollment-1".into()),
        Some("ceremony-1".into()),
        Some(CredentialRef::new("approval-key-1").unwrap()),
        VerificationStrength::new("service-verified-phone-approval").unwrap(),
        1,
        vec![
            cairn_common::identity::ProofAlgorithm::P256EcdsaSha256,
            cairn_common::identity::ProofAlgorithm::Ed25519,
        ],
    )
    .unwrap();
    let evidence = AppearanceEvidence::new(
        AppearanceTransport::AuthenticatedOperator,
        Address::Invoke { origin: None },
        verification,
        1,
        None,
    )
    .unwrap();
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

async fn accept_shown(
    orch: &Orchestrator,
    card: &OperatorRequest,
    (principal, appearance): (PrincipalRef, AppearanceSnapshot),
) -> AcceptOutcome {
    accept(
        orch,
        &card.id,
        card.revision,
        card.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
    )
    .await
    .unwrap()
}

#[tokio::test]
async fn a_drain_revision_alone_rebinds_and_a_new_drain_generation_answers_changed() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::LiftDrain);
    let card = file_machine_lift(&orch).await;
    consumer
        .facts
        .lock()
        .unwrap()
        .drain
        .as_mut()
        .unwrap()
        .machine_revision = 10;
    let accepted = accept_card(&orch, &card).await.unwrap();
    let bound = &accepted.attempts[0].acceptance;
    assert_eq!(bound.drain.as_ref().unwrap().machine_revision, 10);
    assert_eq!(bound.facts_version, card.facts.as_ref().unwrap().version);

    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::LiftDrain);
    let card = file_machine_lift(&orch).await;
    consumer
        .facts
        .lock()
        .unwrap()
        .drain
        .as_mut()
        .unwrap()
        .generation = 8;
    let AcceptOutcome::Changed {
        request,
        changes,
        summary,
    } = accept_shown(&orch, &card, local_operator()).await
    else {
        panic!("another operator drain must be re-read");
    };
    assert!(changes
        .iter()
        .any(|change| change.field == materiality::FactField::DrainGeneration));
    assert!(!summary.contains("refresh"), "{summary}");
    let accepted = accept_card(&orch, &request).await.unwrap();
    assert_eq!(
        accepted.attempts[0]
            .acceptance
            .drain
            .as_ref()
            .unwrap()
            .generation,
        8
    );
}

#[tokio::test]
async fn durable_operator_requests_require_locally_carried_evidence() {
    for kind in [RequestKind::Rebuild, RequestKind::LiftDrain] {
        let credential = operator().1;
        assert!(meets_policy(kind, &credential, None).is_err());
        assert!(meets_policy(kind, &phone_operator().1, None).is_err());
        assert!(meets_policy(kind, &local_operator().1, None).is_ok());
    }
}

#[tokio::test]
async fn landing_policy_refuses_unless_base_merge_policy_is_disabled() {
    use fenced_command::declared::landing_policy;
    let orch = fixture().await;
    policy(&orch, true).await;
    let error = landing_policy(&orch, "project", "bump").await.unwrap_err();
    assert!(
        error.contains("'bump'")
            && error.contains("human_base_merge_policy")
            && error.contains("provably-human"),
        "{error}"
    );
    assert!(landing_policy(&orch, " ", "bump")
        .await
        .unwrap_err()
        .contains("cannot be identified"));
    policy(&orch, false).await;
    landing_policy(&orch, "project", "bump").await.unwrap();
}

#[tokio::test]
async fn checked_lifecycle_rejects_duplicate_claim_missing_record_and_replayed_context() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    assert!(dispatch_accepted(&orch, "no-record").await.is_err());
    let card = file_rebuild(&orch, "run", "rebuild").await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    assert_eq!(accepted.state, RequestState::Accepted);
    let event = &accepted.attempts[0].authorization_event_id;
    dispatch_accepted(&orch, event).await.unwrap();
    assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    assert!(dispatch_accepted(&orch, event).await.is_err());
    let context = consumer.context();
    context.recheck(&orch).await.unwrap();
    assert_eq!(
        get(&orch, &card.id).await.unwrap().unwrap().state,
        RequestState::Acting
    );
    assert!(context
        .report(
            &orch,
            "unverified",
            report(RequestAttemptOutcome::Done, false, true)
        )
        .await
        .is_err());
    let mut wrong_built = report(RequestAttemptOutcome::Done, true, true);
    wrong_built.built_commit = Some(commit('c'));
    assert!(context
        .report(&orch, "wrong-built", wrong_built)
        .await
        .is_err());
    assert!(context
        .report(
            &orch,
            "unsettled-success",
            report(RequestAttemptOutcome::Done, true, false)
        )
        .await
        .is_err());
    assert_eq!(
        get(&orch, &card.id).await.unwrap().unwrap().state,
        RequestState::Acting
    );
    let mut fabricated = consumer.context();
    fabricated.event_id = "no-record".into();
    assert!(fabricated.recheck(&orch).await.is_err());
    let mut wrong_commit = consumer.context();
    wrong_commit.acceptance.candidate_commit = Some(commit('c'));
    assert!(wrong_commit.recheck(&orch).await.is_err());
    let mut wrong_claim = consumer.context();
    wrong_claim.claim_id = "other-claim".into();
    assert!(wrong_claim.recheck(&orch).await.is_err());
    context
        .recheck_for(&orch, context.acceptance())
        .await
        .unwrap();
    for field in [
        "commit",
        "kind",
        "actor",
        "target",
        "install",
        "generation",
        "base",
        "membership",
        "facts",
    ] {
        let mut wrong = consumer.context();
        match field {
            "commit" => wrong.acceptance.candidate_commit = Some(commit('c')),
            "kind" => wrong.acceptance.kind = RequestKind::LiftDrain,
            "actor" => wrong.acceptance.actor_id = "other.actor".into(),
            "target" => wrong.acceptance.target = Some("2.0.0".into()),
            "install" => wrong.acceptance.install_id = "other-install".into(),
            "generation" => {
                wrong.acceptance.drain = TestConsumer::new(RequestKind::LiftDrain)
                    .facts
                    .lock()
                    .unwrap()
                    .drain
                    .clone()
            }
            "base" => wrong.acceptance.base_commit = Some(commit('c')),
            "membership" => wrong.acceptance.request_ids.push("other-request".into()),
            "facts" => wrong.acceptance.facts_version += 1,
            _ => unreachable!(),
        }
        assert!(
            context
                .recheck_for(&orch, wrong.acceptance())
                .await
                .unwrap_err()
                .contains("Intended privileged act"),
            "{field}"
        );
        assert!(wrong.recheck(&orch).await.is_err(), "{field}");
    }
    context
        .report(
            &orch,
            "verified-done",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    context
        .report(
            &orch,
            "verified-done",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    let done = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done);
    assert_eq!(done.attempts[0].outcome, Some(RequestAttemptOutcome::Done));
    assert!(context.recheck(&orch).await.is_err());
    assert!(dispatch_accepted(&orch, event).await.is_err());
}

#[tokio::test]
async fn unsettled_failure_retains_the_fence_until_positive_settlement() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "first").await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let context = consumer.context();
    let successor = file_rebuild(&orch, "thread-run", "late").await;
    context
        .report(
            &orch,
            "unknown-liveness",
            report(RequestAttemptOutcome::Inconclusive, true, false),
        )
        .await
        .unwrap();
    let current = get(&orch, &successor.id).await.unwrap().unwrap();
    assert!(accept_card(&orch, &current).await.is_err());
    assert!(context.recheck(&orch).await.is_err());
    context
        .report(
            &orch,
            "positive-settlement",
            report(RequestAttemptOutcome::Failed, true, true),
        )
        .await
        .unwrap();
    let reopened = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    assert!(accept_card(&orch, &reopened).await.is_ok());
}

#[tokio::test]
async fn parent_withdrawal_uses_current_issue_lineage_and_selects_only_one_origin() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    for statement in [
        "INSERT INTO threads(id,project_id,name,created_at,updated_at) VALUES('other','project','other',1,1)",
        "INSERT INTO threads(id,project_id,name,parent_thread_id,created_at,updated_at) VALUES('child-thread','project','child-thread','thread',1,1)",
        "INSERT INTO issues(id,project_id,number,title,status,parent_issue_id,created_at,updated_at) VALUES('nested','project',2,'Nested','active','issue',1,1)",
        "INSERT INTO jobs(id,project_id,thread_id,node_name,status,created_at,updated_at,uri_segment) VALUES('other-job','project','other','Other','running',1,1,'thread'),('child-thread-job','project','child-thread','Child thread','running',1,1,'thread')",
        "INSERT INTO jobs(id,project_id,thread_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('thread-task','project','thread','thread-job','Thread task','running',1,1,'task')",
        "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('nested-execution','recipe','nested','project','running',1,1)",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('nested-job','nested-execution','nested','project','Builder','running',1,1,'builder')",
        "INSERT INTO jobs(id,execution_id,issue_id,project_id,parent_job_id,node_name,status,created_at,updated_at,uri_segment) VALUES('nested-task','nested-execution','nested','project','nested-job','Nested task','running',1,1,'first'),('deep-task','nested-execution','nested','project','nested-task','Deep task','running',1,1,'second')",
        "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('deep-run','project','nested','deep-task','live',1,1,'resume')",
        "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('other-run','project','other-job','live',1,1,'resume'),('child-thread-run','project','child-thread-job','live',1,1,'resume'),('thread-task-run','project','thread-task','live',1,1,'resume')",
    ] {
        sql(&orch, statement).await;
    }

    let issue = "cairn://p/project/1";
    let nested = "cairn://p/project/2";
    let parent = "cairn://p/project/devops";
    let unrelated = "cairn://p/project/devops/child-thread";
    let card = file_rebuild(&orch, "run", "issue node").await;
    for (run, rationale) in [
        ("deep-run", "nested issue task"),
        ("child-thread-run", "not an issue"),
        ("thread-run", "parent's own filing"),
    ] {
        assert_eq!(file_rebuild(&orch, run, rationale).await.id, card.id);
    }
    let call = |run, origin: Option<&str>, reason: Option<&str>| {
        let mut payload = json!({"withdraw":true});
        if let Some(origin) = origin {
            payload["origin"] = json!(origin);
        }
        if let Some(reason) = reason {
            payload["reason"] = json!(reason);
        }
        let callback = callback(run);
        let input = WithdrawalInput::parse(&payload).unwrap();
        let orch = &orch;
        let id = &card.id;
        async move { withdraw_with(orch, &callback, id, input).await }
    };
    let own = call("thread-run", None, None).await.unwrap();
    assert_eq!(own.request.state, RequestState::Open);
    assert_eq!(
        own.request
            .requesters
            .iter()
            .find(|c| c.origin_uri == parent)
            .unwrap()
            .withdrawal
            .as_ref()
            .unwrap()
            .withdrawer_uri,
        parent
    );
    let revision = own.request.revision;
    for (run, target) in [
        ("other-run", Some(issue)),
        ("run", Some(nested)),
        ("thread-run", Some(unrelated)),
        ("thread-run", Some("cairn://p/project/999")),
        ("thread-run", None),
    ] {
        let error = call(run, target, None)
            .await
            .err()
            .expect("no standing or ambiguous");
        assert!(error.contains("nothing was withdrawn"), "{error}");
        assert!(error.contains(nested) && error.contains(issue), "{error}");
        if target.is_some() {
            assert!(error.contains(parent), "{error}");
        }
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().revision,
            revision
        );
    }

    sql(
        &orch,
        "UPDATE issues SET parent_thread_id='other' WHERE id='issue'",
    )
    .await;
    let refusal = call("thread-run", Some(issue), None).await.err().unwrap();
    assert!(
        refusal.contains("cairn://p/project/other") && refusal.contains("nothing was withdrawn"),
        "{refusal}"
    );
    assert_eq!(
        get(&orch, &card.id).await.unwrap().unwrap().revision,
        revision
    );
    call("other-run", Some(issue), None).await.unwrap();
    sql(
        &orch,
        "UPDATE issues SET parent_thread_id='thread' WHERE id='issue'",
    )
    .await;

    let task = origin(&orch, &callback("thread-task-run")).await.unwrap();
    let result = call("thread-task-run", None, Some("superseded"))
        .await
        .unwrap();
    assert_eq!(result.request.state, RequestState::Open);
    let read = get(&orch, &card.id).await.unwrap().unwrap();
    let contribution = read
        .requesters
        .iter()
        .find(|c| c.origin_uri == nested)
        .unwrap();
    assert!(!contribution.active);
    let withdrawal = contribution.withdrawal.as_ref().unwrap();
    assert_eq!(withdrawal.withdrawer_uri, parent);
    assert_eq!(
        withdrawal.withdrawer_home.as_deref(),
        Some(task.home.as_str())
    );
    assert_eq!(withdrawal.reason.as_deref(), Some("superseded"));
    assert_eq!(
        read.requesters
            .iter()
            .filter(|c| c.active)
            .map(|c| c.origin_uri.as_str())
            .collect::<Vec<_>>(),
        [unrelated]
    );
    assert_eq!(
        call("child-thread-run", None, None)
            .await
            .unwrap()
            .request
            .state,
        RequestState::Withdrawn
    );
}

#[tokio::test]
async fn withdrawal_and_decline_do_not_grant_or_cancel_an_accepted_act() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let first = file_rebuild(&orch, "run", "issue asks").await;
    let joined = file_rebuild(&orch, "thread-run", "thread asks").await;
    assert_eq!(first.id, joined.id);
    let remaining = withdraw(&orch, &callback("run"), &first.id).await.unwrap();
    assert_eq!(remaining.state, RequestState::Open);
    assert_eq!(remaining.requesters.iter().filter(|r| r.active).count(), 1);
    let (p, a) = operator();
    assert!(
        decline(&orch, &remaining.id, remaining.revision, "  ", &p, &a)
            .await
            .is_err()
    );
    let declined = decline(&orch, &remaining.id, remaining.revision, "not now", &p, &a)
        .await
        .unwrap();
    assert_eq!(declined.state, RequestState::Declined);
    assert!(declined.attempts.is_empty());
    let next = file_rebuild(&orch, "run", "again").await;
    accept_card(&orch, &next).await.unwrap();
    assert!(withdraw(&orch, &callback("run"), &next.id).await.is_err());
}

#[test]
fn waiting_uris_reject_resources_and_noncanonical_addresses_and_deduplicate() {
    assert_eq!(
        waiting_uris(vec![
            "cairn://p/project/1".into(),
            "cairn://p/project/1".into()
        ])
        .unwrap(),
        vec!["cairn://p/project/1"]
    );
    for bad in [
        "cairn://requests/id",
        "cairn://p/PROJECT/1",
        "cairn://p/project/1/1/builder",
        "cairn://p/project/devops/messages",
    ] {
        assert!(waiting_uris(vec![bad.into()]).is_err(), "{bad}");
    }
    assert!(waiting_uris(vec!["cairn://p/project/1".into(); 101]).is_err());
}

#[tokio::test]
async fn settled_failure_preserves_attempt_and_joins_late_successor_before_fresh_acceptance() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let first = file_rebuild(&orch, "run", "first").await;
    let accepted = accept_card(&orch, &first).await.unwrap();
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let old = consumer.context();
    let late = file_rebuild(&orch, "thread-run", "late").await;
    old.report(
        &orch,
        "settled-failure",
        report(RequestAttemptOutcome::Failed, true, true),
    )
    .await
    .unwrap();
    let reopened = get(&orch, &first.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    assert!(reopened.member_request_ids.contains(&first.id));
    assert!(reopened.member_request_ids.contains(&late.id));
    assert_eq!(
        reopened.attempts[0].outcome,
        Some(RequestAttemptOutcome::Failed)
    );
    assert_gate(&orch, &reopened, "accepted", true).await;
    assert_gate(&orch, &reopened, "done", false).await;
    assert_gate(&orch, &late, "accepted", false).await;
    assert_gate(&orch, &late, "done", false).await;
    let fresh = accept_card(&orch, &reopened).await.unwrap();
    let attempt = fresh
        .attempts
        .iter()
        .find(|a| a.state == RequestState::Accepted)
        .unwrap();
    assert_ne!(attempt.id, old.acceptance().attempt_id);
    assert_eq!(attempt.acceptance.request_ids.len(), 2);
    assert_gate(&orch, &late, "accepted", true).await;
    assert!(old.recheck(&orch).await.is_err());
    assert!(reopened.fulfilled_by_attempt.is_none());
    assert!(reopened
        .requesters
        .iter()
        .all(|c| c.satisfied_by_attempt.is_none()));
}

#[tokio::test]
async fn a_preference_draft_survives_an_unrelated_save_and_uses_the_desktop_credential() {
    let orch = fixture().await;
    let before = orch.get_settings();
    let section = cairn_uri::SettingsSection::BugReports;
    let (_, baseline) = settings_change::document_snapshot(&orch, section).unwrap();
    let filed = settings_change::propose(
        &orch,
        &callback("run"),
        section,
        &json!({"value": !before.bug_reports, "wait": false}),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    assert_eq!(
        filed.verification_floor,
        cairn_common::identity::VerificationLevel::OperatorCredential
    );
    let facts: cairn_common::requests::SettingsChangeFacts =
        serde_json::from_str(filed.target.as_deref().unwrap()).unwrap();
    assert_eq!(facts.diff.len(), 1);
    assert_eq!(facts.diff[0].path, ["bugReports"]);
    assert_eq!(facts.diff[0].from, json!(before.bug_reports));
    assert_eq!(facts.diff[0].to, json!(!before.bug_reports));
    assert_eq!(orch.get_settings().bug_reports, before.bug_reports);
    orch.update_settings(crate::models::UpdateSettings {
        orphan_cleanup_days: Some(before.orphan_cleanup_days.saturating_add(1)),
        ..Default::default()
    })
    .unwrap();
    let (principal, appearance) = operator();
    let accepted = accepted(
        accept(
            &orch,
            &filed.id,
            filed.revision,
            filed.facts.unwrap().version,
            &principal,
            &appearance,
        )
        .await,
    )
    .unwrap();
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    assert_eq!(
        require_request(&orch, &filed.id).await.unwrap().state,
        RequestState::Done
    );
    assert_ne!(orch.get_settings().bug_reports, before.bug_reports);
    let prior_patch = json!({"value": before.bug_reports, "wait": false});
    assert!(settings_change::propose_against(
        &orch,
        &callback("run"),
        section,
        &prior_patch,
        false,
        Some(&baseline),
    )
    .await
    .unwrap_err()
    .contains("Settings changed"));
    assert!(settings_change::apply_with_grant(
        &orch,
        &callback("run"),
        section,
        &prior_patch,
        Some(&baseline),
    )
    .await
    .unwrap_err()
    .contains("Settings changed"));
}

#[tokio::test]
async fn owned_settings_apply_the_revised_intent_at_its_reviewed_floor() {
    use cairn_common::identity::VerificationLevel::{LocalUserVerification, OperatorCredential};
    use cairn_uri::SettingsSection;

    crate::config::secrets::mock_keychain::install();
    let orch = fixture().await;
    std::fs::write(
        cairn_config::settings::get_settings_path(&orch.config_dir),
        "enabledProviders: [claude, codex, ollama]\n",
    )
    .unwrap();

    let rows = [
        (
            SettingsSection::EnabledProviders,
            OperatorCredential,
            json!({"enabledProviders":["claude","ollama"]}),
            json!({"enabledProviders":["claude","codex"]}),
        ),
        (
            SettingsSection::Channels,
            LocalUserVerification,
            json!({"app":{"purpose":"Initial attention"}}),
            json!({"app":{"purpose":"Operations alerts"}}),
        ),
        (
            SettingsSection::ServedApi,
            LocalUserVerification,
            json!({"bind":"127.0.0.1:45123"}),
            json!({"bind":"127.0.0.1:45124"}),
        ),
        (
            SettingsSection::GitIdentities,
            LocalUserVerification,
            json!({"add":[{"label":"Release", "name":"Release Agent", "email":"release@example.invalid"}]}),
            json!({"add":[{"label":"Release", "name":"Release Bot", "email":"release@example.invalid"}]}),
        ),
        (
            SettingsSection::BuildServices,
            LocalUserVerification,
            json!({"op":"upsert", "name":"review-cache", "config":{"enabled":false, "start":["cache","--scope=old"]}}),
            json!({"op":"upsert", "name":"review-cache", "config":{"enabled":false, "start":["cache","--scope=release builds"]}}),
        ),
        (
            SettingsSection::Inference,
            OperatorCredential,
            json!({"profiles":{"first":{"verbs":["complete"]}}}),
            json!({"profiles":{"review-model":{"verbs":["complete"]}}}),
        ),
    ];
    for (section, floor, proposed, revised) in rows {
        let before = settings_change::document_snapshot(&orch, section).unwrap();
        let card = settings_change::propose(
            &orch,
            &callback("run"),
            section,
            &json!({"value":proposed,"fromDigest":before.1,"wait":false}),
            false,
        )
        .await
        .unwrap()
        .unwrap()
        .request;
        let original = settings_change::draft(card.target.as_deref()).unwrap();
        assert!(!original.edited_by_operator);
        assert!(!original.diff.is_empty(), "{section}");
        assert_eq!(card.verification_floor, floor, "{section}");

        let updated = settings_change::revise(&orch, &card.id, card.revision, revised)
            .await
            .unwrap();
        let reviewed = settings_change::draft(updated.target.as_deref()).unwrap();
        assert_eq!(reviewed.proposer, original.proposer, "{section}");
        assert!(reviewed.edited_by_operator, "{section}");
        assert_ne!(reviewed.diff, original.diff, "{section}");

        let version = updated.facts.as_ref().unwrap().version;
        if floor == LocalUserVerification {
            let (principal, appearance) = operator();
            assert!(
                accept(
                    &orch,
                    &card.id,
                    updated.revision,
                    version,
                    &principal,
                    &appearance
                )
                .await
                .is_err(),
                "{section} did not enforce its verification floor"
            );
        }
        assert_eq!(
            settings_change::document_snapshot(&orch, section).unwrap(),
            before
        );
        let (principal, appearance) = if floor == LocalUserVerification {
            local_operator()
        } else {
            operator()
        };
        let accepted = accepted(
            accept(
                &orch,
                &card.id,
                updated.revision,
                version,
                &principal,
                &appearance,
            )
            .await,
        )
        .unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let done = require_request(&orch, &card.id).await.unwrap();
        assert_eq!(
            done.state,
            RequestState::Done,
            "{section}: {:?}",
            done.report
        );
        assert_eq!(
            settings_change::draft(done.target.as_deref()).unwrap(),
            reviewed
        );
        assert_eq!(done.attempts[0].acceptance.appearance, appearance);
        assert_ne!(
            settings_change::document_snapshot(&orch, section).unwrap(),
            before
        );
    }
}

#[tokio::test]
async fn channel_confirmation_refuses_a_bad_token_without_leaking_it_or_saving_settings() {
    use sha2::{Digest, Sha256};

    const TOKEN: &str = "123:settings-confirm-disposable-sentinel";
    crate::config::secrets::mock_keychain::install();
    let orch = fixture().await;
    let section = cairn_uri::SettingsSection::Channels;
    let before = settings_change::document_snapshot(&orch, section).unwrap();
    let card = settings_change::propose(
        &orch,
        &callback("run"),
        section,
        &json!({"value":{"telegram":{"chatId":"123","token":"set"}},"wait":false}),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    let version = card.facts.as_ref().unwrap().version;
    let (principal, verified) = local_operator();
    for invalid in [json!({}), json!({"telegramToken":TOKEN,"extra":TOKEN})] {
        assert!(confirm_settings_secrets(
            &orch,
            &card.id,
            card.revision,
            version,
            &principal,
            &verified,
            serde_json::from_value(invalid).unwrap()
        )
        .await
        .is_err());
    }
    let outcome = confirm_settings_secrets(
        &orch,
        &card.id,
        card.revision,
        version,
        &principal,
        &verified,
        serde_json::from_value(json!({"telegramToken": TOKEN})).unwrap(),
    )
    .await
    .unwrap();
    let AcceptOutcome::Accepted { request } = outcome else {
        panic!("expected an inline attempt")
    };
    assert_eq!(request.state, RequestState::Open);
    let [attempt] = request.attempts.as_slice() else {
        panic!("expected one confirmation attempt")
    };
    assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Failed));
    assert!(attempt
        .report
        .as_ref()
        .unwrap()
        .to_string()
        .contains("bot's own ID"));
    assert_eq!(
        settings_change::document_snapshot(&orch, section).unwrap(),
        before
    );
    let evidence = serde_json::to_string(&request).unwrap();
    assert!(!evidence.contains(TOKEN));
    assert!(!evidence.contains(&format!("{:x}", Sha256::digest(TOKEN.as_bytes()))));
}

#[tokio::test]
async fn github_draft_requires_a_current_snapshot_and_bound_browser_return() {
    use cairn_uri::SettingsSection;

    let orch = fixture().await;
    let origin = callback("run");
    for value in [
        json!({"connect": false}),
        json!({"connect": true, "app": 42}),
    ] {
        assert!(settings_change::propose(
            &orch,
            &origin,
            SettingsSection::Github,
            &json!({"wait": false, "value": value}),
            false,
        )
        .await
        .is_err());
    }

    let filed = settings_change::propose(
        &orch,
        &origin,
        SettingsSection::Github,
        &json!({"wait": false, "value": {"connect": true}}),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    assert_eq!(filed.state, RequestState::Open);
    assert!(settings_change::pending_github_connect(&orch, &filed.id).is_none());
    assert!(
        settings_change::return_github_connect(&orch, "unbound", "unused".into())
            .await
            .is_err()
    );
    assert_eq!(
        settings_change::github_snapshot(&orch).await.unwrap().0["authorized"],
        false
    );

    crate::github::credentials::update_github_credentials(&orch.db.local, |credentials| {
        credentials.app_id = Some(42);
    })
    .await
    .unwrap();
    assert!(accept_card(&orch, &filed).await.is_err());
    let current = require_request(&orch, &filed.id).await.unwrap();
    assert!(current.attempts.is_empty());
    assert!(settings_change::pending_github_connect(&orch, &filed.id).is_none());
}

async fn github_connect_draft(orch: &Orchestrator, run: &str) -> OperatorRequest {
    settings_change::propose(
        orch,
        &callback(run),
        cairn_uri::SettingsSection::Github,
        &json!({"wait": false, "value": {"connect": true}}),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request
}

async fn github_claim(orch: &Orchestrator, draft: &OperatorRequest) -> AcceptedRequestContext {
    let accepted = accept_card(orch, draft).await.unwrap();
    let attempt = &accepted.attempts[0];
    store::claim_request(
        &orch.db.local,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        "github-test-claim",
        now(),
    )
    .await
    .unwrap();
    recover_claimed_request(
        orch,
        &attempt.authorization_event_id,
        &attempt.acceptance,
        orch.operator_requests.consumer("settings_change").unwrap(),
    )
    .await
    .unwrap()
}

fn github_test_credentials() -> crate::github::manifest::ManifestResponse {
    crate::github::manifest::ManifestResponse {
        id: 42,
        slug: "test-app".into(),
        name: "Test App".into(),
        webhook_secret: "test-webhook-secret".into(),
        pem: "test-private-key".into(),
    }
}

async fn github_run<F>(
    orch: Orchestrator,
    context: AcceptedRequestContext,
    timeout: std::time::Duration,
    exchange: impl FnOnce(String) -> F,
) -> Result<(), String>
where
    F: std::future::Future<Output = Result<crate::github::manifest::ManifestResponse, String>>,
{
    let facts = settings_change::draft(context.acceptance().target.as_deref()).unwrap();
    settings_change::connect_github_with(
        &orch,
        &context,
        &facts,
        async { Ok("http://127.0.0.1/github/setup".into()) },
        exchange,
        timeout,
    )
    .await
}

async fn github_browser_state(orch: &Orchestrator, request: &OperatorRequest) -> String {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if let Some(url) = settings_change::pending_github_connect(orch, &request.id) {
                break url::Url::parse(&url)
                    .unwrap()
                    .query_pairs()
                    .find(|(key, _)| key == "state")
                    .unwrap()
                    .1
                    .into_owned();
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("GitHub runner should publish a browser URL")
}

async fn github_reports(orch: &Orchestrator, context: &AcceptedRequestContext) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT id FROM request_report_receipts WHERE attempt_id=?1",
            (context.acceptance().attempt_id.clone(),),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

#[tokio::test]
async fn github_connect_stays_acting_until_credentials_then_reports_done_once() {
    let orch = fixture().await;
    let draft = github_connect_draft(&orch, "run").await;
    let context = github_claim(&orch, &draft).await;
    let other = github_connect_draft(&orch, "thread-run").await;
    assert_ne!(draft.id, other.id);
    assert_eq!(other.state, RequestState::Open);

    let (started, exchange_started) = tokio::sync::oneshot::channel();
    let (finish, exchanged) = tokio::sync::oneshot::channel();
    let runner = cairn_common::task::spawn(github_run(
        orch.clone(),
        context.clone(),
        std::time::Duration::from_secs(10),
        |code| async move {
            assert_eq!(code, "accepted-code");
            started.send(()).unwrap();
            exchanged.await.unwrap();
            Ok(github_test_credentials())
        },
    ));

    let state = github_browser_state(&orch, &draft).await;
    assert!(
        settings_change::return_github_connect(&orch, "wrong", "rejected".into())
            .await
            .unwrap_err()
            .contains("no longer active")
    );
    assert_eq!(github_browser_state(&orch, &draft).await, state);
    assert_eq!(
        require_request(&orch, &draft.id).await.unwrap().state,
        RequestState::Acting
    );
    assert!(github_reports(&orch, &context).await.is_empty());

    let browser = cairn_common::task::spawn({
        let orch = orch.clone();
        let state = state.clone();
        async move {
            settings_change::return_github_connect(&orch, &state, "accepted-code".into()).await
        }
    });
    tokio::time::timeout(std::time::Duration::from_secs(5), exchange_started)
        .await
        .unwrap()
        .unwrap();
    assert!(
        settings_change::return_github_connect(&orch, &state, "duplicate".into())
            .await
            .unwrap_err()
            .contains("no longer active")
    );
    assert_eq!(
        require_request(&orch, &draft.id).await.unwrap().state,
        RequestState::Acting
    );
    assert_eq!(
        settings_change::github_snapshot(&orch).await.unwrap().0["authorized"],
        false
    );
    assert!(github_reports(&orch, &context).await.is_empty());

    finish.send(()).unwrap();
    browser.await.unwrap().unwrap();
    assert_eq!(
        settings_change::github_snapshot(&orch).await.unwrap().0["authorized"],
        true
    );
    assert_eq!(
        require_request(&orch, &draft.id).await.unwrap().state,
        RequestState::Done
    );
    runner.await.unwrap().unwrap();
    assert_eq!(github_reports(&orch, &context).await.len(), 1);
    let stale = require_request(&orch, &other.id).await.unwrap();
    assert_eq!(stale.state, RequestState::Withdrawn);
    assert_eq!(stale.report.unwrap()["decision"], "stale");
    assert!(settings_change::pending_github_connect(&orch, &draft.id).is_none());
}

#[tokio::test]
async fn github_connect_reports_exchange_failure_timeout_and_cancel() {
    for (mode, error) in [
        ("exchange", "GitHub exchange refused"),
        ("timeout", "GitHub connection timed out"),
        ("cancel", "GitHub connection was cancelled"),
    ] {
        let orch = fixture().await;
        let draft = github_connect_draft(&orch, "run").await;
        let context = github_claim(&orch, &draft).await;
        let timeout = if mode == "timeout" {
            std::time::Duration::ZERO
        } else {
            std::time::Duration::from_secs(10)
        };
        let runner = cairn_common::task::spawn(github_run(
            orch.clone(),
            context.clone(),
            timeout,
            move |_| async move {
                assert_eq!(mode, "exchange");
                Err(error.to_owned())
            },
        ));
        if mode != "timeout" {
            let state = github_browser_state(&orch, &draft).await;
            if mode == "cancel" {
                assert!(
                    settings_change::cancel_github_connect(&orch, "other-request")
                        .await
                        .is_err()
                );
                settings_change::cancel_github_connect(&orch, &draft.id)
                    .await
                    .unwrap();
                assert_eq!(github_reports(&orch, &context).await.len(), 1);
                assert!(settings_change::cancel_github_connect(&orch, &draft.id)
                    .await
                    .is_err());
            } else {
                assert_eq!(
                    settings_change::return_github_connect(&orch, &state, "accepted-code".into())
                        .await
                        .unwrap_err(),
                    error,
                );
            }
        }
        runner.await.unwrap().unwrap();
        assert!(settings_change::pending_github_connect(&orch, &draft.id).is_none());
        assert_eq!(
            settings_change::github_snapshot(&orch).await.unwrap().0["authorized"],
            false
        );
        let attempt = store::get_attempt_by_event(&orch.db.local, context.authorization_event_id())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Failed));
        assert_eq!(attempt.report.unwrap()["evidence"]["error"], error);
        assert_eq!(github_reports(&orch, &context).await.len(), 1);
    }
}

#[tokio::test]
async fn github_connect_recovers_an_interrupted_browser_wait() {
    let orch = fixture().await;
    let draft = github_connect_draft(&orch, "run").await;
    let context = github_claim(&orch, &draft).await;
    let runner = cairn_common::task::spawn(github_run(
        orch.clone(),
        context.clone(),
        std::time::Duration::from_secs(10),
        |_| async { panic!("the browser never returned") },
    ));
    let state = github_browser_state(&orch, &draft).await;
    runner.abort();
    assert!(runner.await.unwrap_err().is_cancelled());
    assert_eq!(
        require_request(&orch, &draft.id).await.unwrap().state,
        RequestState::Acting
    );

    for _ in 0..2 {
        settings_change::recover_inline_settings_attempts(&orch)
            .await
            .unwrap();
    }
    let attempt = store::get_attempt_by_event(&orch.db.local, context.authorization_event_id())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Inconclusive));
    assert_eq!(
        attempt.report.unwrap()["evidence"]["error"],
        "GitHub connection was interrupted. Check GitHub settings before trying again."
    );
    assert_eq!(github_reports(&orch, &context).await.len(), 1);
    assert!(
        settings_change::return_github_connect(&orch, &state, "late".into())
            .await
            .is_err()
    );
}

#[derive(Clone, Default)]
struct AccountsTrace {
    text: Arc<Mutex<String>>,
    next_span: Arc<std::sync::atomic::AtomicU64>,
}

impl tracing::field::Visit for AccountsTrace {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        use std::fmt::Write as _;
        let _ = writeln!(self.text.lock().unwrap(), "{}={value:?}", field.name());
    }
}

impl tracing::Subscriber for AccountsTrace {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }

    fn new_span(&self, attributes: &tracing::span::Attributes<'_>) -> tracing::Id {
        attributes.record(&mut self.clone());
        tracing::Id::from_u64(
            self.next_span
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1,
        )
    }

    fn record(&self, _: &tracing::Id, values: &tracing::span::Record<'_>) {
        values.record(&mut self.clone());
    }

    fn record_follows_from(&self, _: &tracing::Id, _: &tracing::Id) {}

    fn event(&self, event: &tracing::Event<'_>) {
        event.record(&mut self.clone());
    }

    fn enter(&self, _: &tracing::Id) {}

    fn exit(&self, _: &tracing::Id) {}
}

#[tokio::test(flavor = "current_thread")]
async fn accounts_confirmation_stores_the_key_without_putting_it_in_the_request() {
    let orch = fixture().await;
    let traces = AccountsTrace::default();
    let _subscriber = tracing::subscriber::set_default(traces.clone());
    let log_targets = [
        "cairn_core::operator_requests::settings_change",
        "cairn_core::orchestrator::account_events",
        "cairn_core::orchestrator::identity",
    ];
    for target in log_targets {
        crate::log_capture::capture_log(target);
    }
    let (principal, appearance) = operator();
    let filed = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Accounts,
        &json!({
            "wait": false,
            "value": {"add": [{"apiProvider": "openrouter", "label": "Routing", "auth": "api_key"}]}
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    let version = filed.facts.as_ref().unwrap().version;
    assert!(accept(
        &orch,
        &filed.id,
        filed.revision,
        version,
        &principal,
        &appearance
    )
    .await
    .unwrap_err()
    .contains("dedicated desktop confirmation"));
    let proof = security_key::prepare_request_key_verification(
        &orch,
        &filed.id,
        filed.revision,
        version,
        &principal,
        &appearance,
        crate::security::security_key_acts::Signer::SecurityKey,
    )
    .await;
    assert!(matches!(proof, Err(error) if error.contains("dedicated desktop confirmation")));
    use base64::{engine::general_purpose::STANDARD, Engine as _};
    use sha2::{Digest, Sha256};

    const KEY: &str = "accounts-integration-disposable-sentinel";
    let encodings = [
        KEY.to_owned(),
        format!("{:x}", Sha256::digest(KEY.as_bytes())),
        STANDARD.encode(KEY.as_bytes()),
    ];
    let assert_secret_free = |bytes: &[u8]| {
        for encoding in &encodings {
            assert!(!bytes
                .windows(encoding.len())
                .any(|window| window == encoding.as_bytes()));
        }
    };
    let input = |add_index| settings_change::AccountKeyInput {
        add_index,
        key: zeroize::Zeroizing::new(KEY.into()),
    };
    assert!(confirm_accounts_settings_change(
        &orch,
        &filed.id,
        filed.revision,
        version,
        &principal,
        &appearance,
        vec![input(1)],
    )
    .await
    .is_err());
    assert!(settings_change::account_draft_rows(&orch).is_empty());

    let stored = accepted(
        confirm_accounts_settings_change(
            &orch,
            &filed.id,
            filed.revision,
            version,
            &principal,
            &appearance,
            vec![input(0)],
        )
        .await,
    )
    .unwrap();
    assert_eq!(stored.state, RequestState::Done);
    let credentials = orch.get_credential_store().unwrap();
    let account = credentials
        .accounts
        .iter()
        .find(|account| account.label == "Routing")
        .unwrap();
    assert!(
        matches!(&account.auth, crate::credentials::ProviderAuth::ApiKey { value } if value == KEY)
    );
    assert_secret_free(&serde_json::to_vec(&stored).unwrap());

    let add_google = json!([{"apiProvider": "google", "label": "Research", "auth": "api_key"}]);
    let mixed = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Accounts,
        &json!({"wait": false, "value": {"add": add_google, "remove": [account.id]}}),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    let narrowed =
        settings_change::revise(&orch, &mixed.id, mixed.revision, json!({"add": add_google}))
            .await
            .unwrap();
    let mixed_facts = settings_change::draft(mixed.target.as_deref()).unwrap();
    let narrowed_facts = settings_change::draft(narrowed.target.as_deref()).unwrap();
    assert_ne!(narrowed_facts.from_digest, mixed_facts.from_digest);
    use cairn_common::requests::{SettingsValueChange, SettingsValueChangeKind};
    let add_change = SettingsValueChange {
        path: vec!["add".into(), "1".into()],
        kind: SettingsValueChangeKind::Added,
        from: serde_json::Value::Null,
        to: add_google[0].clone(),
    };
    assert_eq!(narrowed_facts.diff, std::slice::from_ref(&add_change));
    let [added, removed] = mixed_facts.diff.as_slice() else {
        panic!("Expected one addition and one removal in the mixed draft");
    };
    assert_eq!(added, &add_change);
    assert_eq!(removed.path, ["remove", account.id.as_str()]);
    assert_eq!(removed.kind, SettingsValueChangeKind::Removed);
    assert!(narrowed_facts.edited_by_operator);

    let interrupted = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Accounts,
        &json!({
            "wait": false,
            "value": {"add": [{"apiProvider": "openrouter", "label": "Interrupted", "auth": "api_key"}]}
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    sql(
        &orch,
        "CREATE TRIGGER interrupt_account_report BEFORE INSERT ON request_report_receipts
         BEGIN SELECT RAISE(ABORT, 'interrupted before report'); END",
    )
    .await;
    let failure = confirm_accounts_settings_change(
        &orch,
        &interrupted.id,
        interrupted.revision,
        interrupted.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
        vec![input(0)],
    )
    .await
    .unwrap_err();
    assert_secret_free(failure.as_bytes());
    let acting = require_request(&orch, &interrupted.id).await.unwrap();
    assert_eq!(acting.state, RequestState::Acting);
    let interrupted_event = &acting.attempts[0].authorization_event_id;
    sql(&orch, "DROP TRIGGER interrupt_account_report").await;
    settings_change::recover_inline_settings_attempts(&orch)
        .await
        .unwrap();
    settings_change::recover_inline_settings_attempts(&orch)
        .await
        .unwrap();
    let recovered = store::get_attempt_by_event(&orch.db.local, interrupted_event)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(recovered.outcome, Some(RequestAttemptOutcome::Inconclusive));
    assert_secret_free(&serde_json::to_vec(&recovered.report).unwrap());
    assert_eq!(
        settings_change::account_draft_rows(&orch)
            .iter()
            .filter(|account| account.label == "Interrupted")
            .count(),
        1,
    );

    let refused_draft = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Accounts,
        &json!({
            "wait": false,
            "value": {"add": [{"apiProvider": "google", "label": "Not saved", "auth": "api_key"}]}
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    let credentials_path = orch.config_dir.join("credentials.yaml");
    let saved_credentials = orch.config_dir.join("test-credentials-backup.yaml");
    std::fs::rename(&credentials_path, &saved_credentials).unwrap();
    std::fs::create_dir(&credentials_path).unwrap();
    let refused = confirm_accounts_settings_change(
        &orch,
        &refused_draft.id,
        refused_draft.revision,
        refused_draft.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
        vec![input(0)],
    )
    .await;
    std::fs::remove_dir(&credentials_path).unwrap();
    std::fs::rename(saved_credentials, credentials_path).unwrap();
    assert_secret_free(refused.unwrap_err().as_bytes());
    let refused_request = require_request(&orch, &refused_draft.id).await.unwrap();
    let attempt = &refused_request.attempts[0];
    assert_eq!(attempt.outcome, Some(RequestAttemptOutcome::Failed));
    assert_secret_free(&serde_json::to_vec(attempt.report.as_ref().unwrap()).unwrap());
    assert!(!settings_change::account_draft_rows(&orch)
        .iter()
        .any(|account| account.label == "Not saved"));

    let stale = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Accounts,
        &json!({
            "wait": false,
            "value": {"add": [{"apiProvider": "openrouter", "label": "Stale", "auth": "api_key"}]}
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    orch.update_account(&account.id, Some("Renamed outside the draft".into()))
        .unwrap();
    match confirm_accounts_settings_change(
        &orch,
        &stale.id,
        stale.revision,
        stale.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
        vec![input(0)],
    )
    .await
    {
        Ok(result) => {
            assert!(matches!(result, AcceptOutcome::Changed { .. }));
            assert_secret_free(&serde_json::to_vec(&result).unwrap());
        }
        Err(error) => assert_secret_free(error.as_bytes()),
    }
    assert!(!settings_change::account_draft_rows(&orch)
        .iter()
        .any(|account| account.label == "Stale"));

    for sql in [
        "SELECT document_json FROM request_facts",
        "SELECT report_json FROM request_report_receipts",
        "SELECT acceptance_json FROM request_attempts",
        "SELECT payload_json FROM request_outbox",
        "SELECT request_acceptance_json FROM authorization_events WHERE request_acceptance_json IS NOT NULL",
    ] {
        let records = orch
            .db
            .local
            .query_all(sql, (), |row| row.text(0))
            .await
            .unwrap();
        for record in records {
            assert_secret_free(record.as_bytes());
        }
    }
    assert_secret_free(traces.text.lock().unwrap().as_bytes());
    for target in log_targets {
        for line in crate::log_capture::captured_log(target) {
            assert_secret_free(line.as_bytes());
        }
    }
    let dispatches = orch
        .db
        .local
        .query_all(
            "SELECT id FROM request_outbox WHERE kind='dispatch'",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert!(dispatches.is_empty());
    for entry in std::fs::read_dir(&orch.config_dir).unwrap().flatten() {
        if entry
            .file_name()
            .to_string_lossy()
            .starts_with("requests.db")
            && entry.path().is_file()
        {
            let bytes = std::fs::read(entry.path()).unwrap();
            assert_secret_free(&bytes);
        }
    }
}

async fn accounts_after_sign_in(orch: &Orchestrator, id: &str) -> OperatorRequest {
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            let request = require_request(orch, id).await.unwrap();
            if request.state != RequestState::Acting {
                return request;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap()
}

#[cfg(unix)]
#[tokio::test]
async fn accounts_confirmation_enables_codex_and_waits_for_its_cli_before_sign_in() {
    use crate::orchestrator::identity::tests::fixture_codex_credentials;
    use cairn_models::managed::{
        codex::CODEX,
        testing::{installed_tools, package_for, pin_for},
        Fetch, FetchError, ManagedTool, RefusingSource,
    };
    use cairn_models::subscription::testing::TempHomes;
    use std::sync::atomic::AtomicBool;
    use std::time::Duration;
    use tokio::sync::oneshot;

    struct Download {
        package: Vec<u8>,
        started: Mutex<Option<oneshot::Sender<()>>>,
        proceed: Mutex<std::sync::mpsc::Receiver<bool>>,
    }

    impl Fetch for Download {
        fn download(
            &self,
            _: &str,
            dest: &std::path::Path,
            _: u64,
            _: &Arc<AtomicBool>,
        ) -> Result<(), FetchError> {
            self.started
                .lock()
                .unwrap()
                .take()
                .unwrap()
                .send(())
                .unwrap();
            if !self
                .proceed
                .lock()
                .unwrap()
                .recv_timeout(Duration::from_secs(30))
                .unwrap_or(false)
            {
                return Err(FetchError::refused("fixture download refused"));
            }
            std::fs::write(dest, &self.package)
                .map_err(|error| FetchError::refused(error.to_string()))
        }
    }

    for mode in ["installed", "missing", "failed", "cancelled"] {
        let folder = tempfile::tempdir().unwrap();
        let homes = Arc::new(TempHomes::new(folder.path()));
        let mut tools = installed_tools();
        let (started, installing) = oneshot::channel();
        let (proceed, download) = std::sync::mpsc::channel();
        if mode != "installed" {
            let version = CODEX.embedded().version;
            let package = package_for(&CODEX, &version, &format!("echo 'codex-cli {version}'"));
            let pin = pin_for(&CODEX, &version, &package);
            tools.codex = Arc::new(
                ManagedTool::new(
                    &CODEX,
                    folder.path().join("codex"),
                    folder.path().join("bin"),
                    Arc::new(RefusingSource),
                    Arc::new(Download {
                        package,
                        started: Mutex::new(Some(started)),
                        proceed: Mutex::new(download),
                    }),
                )
                .with_embedded_pin(pin)
                .prefer_embedded(true),
            );
        }
        let codex = tools.codex.clone();
        let (orch, _) = capturing_fixture_with_model_tools(homes.clone(), Some(tools)).await;
        orch.update_settings(crate::models::UpdateSettings {
            enabled_providers: Some(vec!["claude".into()]),
            ..Default::default()
        })
        .unwrap();
        let filed = settings_change::propose(
            &orch,
            &callback("run"),
            cairn_uri::SettingsSection::Accounts,
            &json!({
                "wait": false,
                "value": {"add": [{"apiProvider": "openai", "label": "Codex work", "auth": "sign_in"}]}
            }),
            false,
        )
        .await
        .unwrap()
        .unwrap()
        .request;
        assert_eq!(orch.enabled_providers(), ["claude"]);
        assert_eq!(codex.installed().is_some(), mode == "installed");
        assert!(orch.install_managed_cli("codex").is_err());

        let id = filed.id.clone();
        let (principal, appearance) = operator();
        let claimed = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            confirm_accounts_settings_change(
                &orch,
                &filed.id,
                filed.revision,
                filed.facts.as_ref().unwrap().version,
                &principal,
                &appearance,
                vec![],
            ),
        )
        .await
        .expect("confirmation must return before the install or browser sign-in finishes");
        assert_eq!(accepted(claimed).unwrap().state, RequestState::Acting);
        if mode != "installed" {
            tokio::time::timeout(Duration::from_secs(5), installing)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(orch.enabled_providers(), ["claude", "codex"]);
            assert_eq!(
                require_request(&orch, &id).await.unwrap().state,
                RequestState::Acting
            );
            assert!(settings_change::pending_accounts_sign_in(&orch, &id)
                .unwrap()
                .is_none());
            if mode == "cancelled" {
                assert!(orch.cancel_managed_install("codex").unwrap());
            }
            proceed.send(mode != "failed").unwrap();
        }
        if mode == "failed" || mode == "cancelled" {
            let reopened = accounts_after_sign_in(&orch, &id).await;
            assert_eq!(reopened.state, RequestState::Open);
            let report = reopened.report.unwrap();
            let error = report["evidence"]["error"].as_str().unwrap();
            assert!(
                error.contains(if mode == "failed" {
                    "fixture download refused"
                } else {
                    "cancelled"
                }),
                "{error}"
            );
            assert!(codex.installed().is_none());
            assert!(settings_change::account_draft_rows(&orch).is_empty());
            assert!(settings_change::pending_accounts_sign_in(&orch, &id)
                .unwrap()
                .is_none());
            continue;
        }

        let pending = tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if let Some(pending) =
                    settings_change::pending_accounts_sign_in(&orch, &id).unwrap()
                {
                    break serde_json::to_value(pending).unwrap();
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(pending["apiProvider"], "openai");
        assert_eq!(orch.enabled_providers(), ["claude", "codex"]);
        assert!(codex.installed().is_some());
        assert_eq!(
            require_request(&orch, &id).await.unwrap().state,
            RequestState::Acting
        );
        let account = homes
            .complete_codex(
                &orch,
                pending["loginId"].as_str().unwrap(),
                fixture_codex_credentials(),
            )
            .unwrap();
        assert_eq!(
            accounts_after_sign_in(&orch, &id).await.state,
            RequestState::Done
        );
        let rows = settings_change::account_draft_rows(&orch);
        assert_eq!(rows[0].id, account.id);
        assert_eq!(rows[0].label, "Codex work");
    }
}

#[tokio::test]
async fn accounts_sign_in_waits_for_the_bound_provider_session() {
    use cairn_models::subscription::{testing::TempHomes, SubmitCodeResult};

    let folder = tempfile::tempdir().unwrap();
    let homes = Arc::new(TempHomes::new(folder.path()));
    let (orch, _) = capturing_fixture_with_model_tools(homes, None).await;
    for cancel in [true, false] {
        let filed = settings_change::propose(
            &orch,
            &callback("run"),
            cairn_uri::SettingsSection::Accounts,
            &json!({
                "wait": false,
                "value": {"add": [{"apiProvider": "anthropic", "label": "Reviewed work", "auth": "sign_in"}]}
            }),
            false,
        )
        .await
        .unwrap()
        .unwrap()
        .request;
        let id = filed.id.clone();
        let (principal, appearance) = operator();
        let claimed = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            confirm_accounts_settings_change(
                &orch,
                &filed.id,
                filed.revision,
                filed.facts.as_ref().unwrap().version,
                &principal,
                &appearance,
                vec![],
            ),
        )
        .await
        .expect("confirmation must return before the install or browser sign-in finishes");
        assert_eq!(accepted(claimed).unwrap().state, RequestState::Acting);
        let pending = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if let Some(pending) =
                    settings_change::pending_accounts_sign_in(&orch, &id).unwrap()
                {
                    break serde_json::to_value(pending).unwrap();
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
        assert_eq!(
            require_request(&orch, &id).await.unwrap().state,
            RequestState::Acting
        );
        assert_eq!(pending["apiProvider"], "anthropic");
        assert!(pending["manualUrl"].is_string());
        assert!(
            settings_change::pending_accounts_sign_in(&orch, "another-request")
                .unwrap()
                .is_none()
        );
        let login_id = pending["loginId"].as_str().unwrap();
        if cancel {
            assert!(orch.subscriptions().cancel_sign_in(&orch, login_id));
            let reopened = accounts_after_sign_in(&orch, &id).await;
            assert_eq!(reopened.state, RequestState::Open);
            let report = reopened.report.unwrap();
            let error = report["evidence"]["error"].as_str().unwrap();
            assert!(error.contains("cancelled"), "{error}");
            assert!(settings_change::account_draft_rows(&orch).is_empty());
        } else {
            let submitted = orch
                .subscriptions()
                .submit_sign_in_code(
                    Arc::new(orch.clone()),
                    login_id.into(),
                    "fixture#code".into(),
                )
                .await
                .unwrap();
            let SubmitCodeResult::Connected { account } = submitted else {
                panic!("the fixture must finish the exact pending sign-in");
            };
            let finished = accounts_after_sign_in(&orch, &id).await;
            assert_eq!(finished.state, RequestState::Done);
            let rows = settings_change::account_draft_rows(&orch);
            assert_eq!(rows[0].id, account.id);
            assert_eq!(rows[0].label, "Reviewed work");
        }
        assert!(settings_change::pending_accounts_sign_in(&orch, &id)
            .unwrap()
            .is_none());
    }
}

#[tokio::test]
async fn a_folder_backup_draft_saves_only_the_revised_and_verified_destination() {
    let orch = fixture().await;
    let folder = tempfile::tempdir().unwrap();
    let canonical = folder.path().canonicalize().unwrap();
    let marker = folder.path().join(crate::backup::destination::MARKER);
    let storage = cairn_config::storage::load_saved_storage(&orch.config_dir);
    let mut destination =
        cairn_config::storage::backup_wire_value(&cairn_config::storage::BackupSettings::default());
    destination["id"] = json!("test-drive");
    let label = "[drive](https://example.invalid) \u{202e}Digest: fake";
    destination["label"] = json!(label);
    destination["target"] = json!({"kind": "directory", "path": folder.path().join(".")});
    let mut multiline = destination.clone();
    multiline["label"] = json!(format!("{label}\nDigest: forged"));
    let error = crate::storage_settings::BackupProposal::load(
        &orch,
        json!({"destination": multiline}),
        storage.digest(),
    )
    .await
    .err()
    .expect("a newline must not reach the card or route");
    assert!(error.contains("backups[].label"), "{error}");
    let initial = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Storage,
        &json!({
            "value": {"destination": destination.clone()},
            "fromDigest": storage.digest(),
            "wait": false
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    assert_eq!(
        initial.verification_floor,
        cairn_common::identity::VerificationLevel::LocalUserVerification
    );
    assert!(!marker.exists());
    let facts = &initial.facts.as_ref().unwrap().document["document"];
    assert_eq!(
        facts["value"]["destination"]["target"]["path"],
        json!(canonical)
    );
    assert!(facts["summary"]
        .as_str()
        .unwrap()
        .contains(&cairn_config::storage::descriptor_value(
            canonical.to_str().unwrap()
        )));
    let summary = facts["summary"].as_str().unwrap();
    assert!(summary.contains(&format!(
        "\"{}\"",
        cairn_config::storage::descriptor_value(label)
    )));
    assert!(!summary.contains(label));
    let mut forged: cairn_common::requests::SettingsChangeFacts =
        serde_json::from_value(facts.clone()).unwrap();
    forged.summary = "Only a label change".into();
    assert!(
        crate::storage_settings::BackupProposal::from_facts(&orch, &forged)
            .await
            .is_err()
    );
    let proposer = facts["proposer"].clone();
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, &callback("run"))
        .await
        .unwrap();
    let agent_appearance = agent.appearance(1).unwrap();
    assert_eq!(proposer, json!(agent_appearance.0));
    for ((principal, appearance), reason) in [
        (agent_appearance, "proven operator attribution"),
        (phone_operator(), "only be confirmed on the Cairn desktop"),
    ] {
        let refusal = accept(
            &orch,
            &initial.id,
            initial.revision,
            initial.facts.as_ref().unwrap().version,
            &principal,
            &appearance,
        )
        .await
        .unwrap_err();
        assert!(refusal.contains(reason), "{refusal}");
    }
    let (principal, appearance) = local_operator();
    assert!(accept(
        &orch,
        summary,
        initial.revision,
        initial.facts.as_ref().unwrap().version,
        &principal,
        &appearance,
    )
    .await
    .is_err());
    let unchanged = require_request(&orch, &initial.id).await.unwrap();
    assert_eq!(unchanged.state, RequestState::Open);
    assert!(unchanged.attempts.is_empty());
    let (credential_principal, credential_appearance) = operator();
    let refusal = accept(
        &orch,
        &initial.id,
        initial.revision,
        initial.facts.as_ref().unwrap().version,
        &credential_principal,
        &credential_appearance,
    )
    .await
    .unwrap_err();
    assert!(
        refusal.contains("requires local user verification"),
        "{refusal}"
    );

    destination["db"]["interval"] = json!("2d");
    let revised = settings_change::revise(
        &orch,
        &initial.id,
        initial.revision,
        json!({"destination": destination}),
    )
    .await
    .unwrap();
    let (principal, appearance) = local_operator();
    let attempt = accept(
        &orch,
        &initial.id,
        initial.revision,
        initial.facts.unwrap().version,
        &principal,
        &appearance,
    )
    .await
    .unwrap();
    assert!(matches!(attempt, AcceptOutcome::Changed { .. }));
    assert!(!marker.exists());
    let approved = accepted(
        accept(
            &orch,
            &revised.id,
            revised.revision,
            revised.facts.as_ref().unwrap().version,
            &principal,
            &appearance,
        )
        .await,
    )
    .unwrap();
    assert!(!marker.exists());
    dispatch_accepted(&orch, &approved.attempts[0].authorization_event_id)
        .await
        .unwrap();

    assert_eq!(
        require_request(&orch, &revised.id).await.unwrap().state,
        RequestState::Done
    );
    let saved = cairn_config::storage::load_saved_storage(&orch.config_dir)
        .settings
        .unwrap();
    let destinations = saved.destinations(&saved.backend);
    assert_eq!(destinations.len(), 1);
    assert!(marker.is_file());
    assert!(matches!(&destinations[0].target,
        cairn_config::storage::DestinationTarget::Directory { path } if std::path::Path::new(path) == canonical));
    let (actor_json, proposer_json, edited) = orch
        .db
        .local
        .query_opt(
            "SELECT actor_principal_json, proposer_principal_json, edited_by_operator
         FROM storage_settings_events WHERE destination_id = 'test-drive'",
            (),
            |row| Ok((row.text(0)?, row.text(1)?, row.i64(2)?)),
        )
        .await
        .unwrap()
        .unwrap();
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&actor_json).unwrap(),
        json!(principal)
    );
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&proposer_json).unwrap(),
        proposer
    );
    assert_ne!(proposer, json!(principal));
    assert_eq!(edited, 1);
    for statement in [
        "UPDATE storage_settings_events SET proposer_principal_json = '{}' WHERE destination_id = 'test-drive'",
        "UPDATE storage_settings_events SET edited_by_operator = 0 WHERE destination_id = 'test-drive'",
    ] {
        let error = orch.db.local.execute(statement, ()).await.unwrap_err();
        assert!(
            error.to_string().contains("storage settings events are immutable once settled"),
            "{error}"
        );
    }
    assert_eq!(destinations[0].id, "test-drive");
    assert_eq!(
        cairn_config::storage::backup_wire_value(&destinations[0].schedule)["db"]["interval"],
        json!("2d")
    );

    use cairn_common::identity::VerificationLevel;
    use cairn_common::operator_act::StorageBackupDestinationAct as Act;
    let current = cairn_config::storage::load_saved_storage(&orch.config_dir);
    let wire = serde_json::to_value(&destinations[0]).unwrap();
    for (pointer, reduced_value) in [
        ("/enabled", json!(false)),
        ("/db/interval", json!("3d")),
        ("/retention/daily", json!(1)),
        ("/minFreeBytes", json!("42949672960")),
    ] {
        let mut candidate = wire.clone();
        *candidate.pointer_mut(pointer).unwrap() = reduced_value;
        let draft = crate::storage_settings::BackupProposal::load(
            &orch,
            json!({"destination": candidate}),
            current.digest(),
        )
        .await
        .unwrap();
        assert_eq!(draft.act_type(), Some(Act::Reduce.into()), "{pointer}");
        assert_eq!(draft.floor(), VerificationLevel::LocalUserVerification);
    }
    let mut renamed = wire;
    renamed["label"] = json!("Renamed drive");
    let plain = crate::storage_settings::BackupProposal::load(
        &orch,
        json!({"destination": renamed}),
        current.digest(),
    )
    .await
    .unwrap();
    assert_eq!(plain.act_type(), None);
    assert_eq!(plain.floor(), VerificationLevel::OperatorCredential);
    let removal = crate::storage_settings::BackupProposal::load(
        &orch,
        json!({"destinationRemove": "test-drive"}),
        current.digest(),
    )
    .await
    .unwrap();
    assert_eq!(removal.act_type(), Some(Act::Remove.into()));
    assert_eq!(removal.floor(), VerificationLevel::LocalUserVerification);
    let snapshot = folder.path().join("stored-snapshot");
    std::fs::write(&snapshot, b"snapshot").unwrap();
    let removal = settings_change::propose(
        &orch,
        &callback("run"),
        cairn_uri::SettingsSection::Storage,
        &json!({
            "value": { "destinationRemove": "test-drive" },
            "fromDigest": current.digest(),
            "wait": false
        }),
        false,
    )
    .await
    .unwrap()
    .unwrap()
    .request;
    let approved = accepted(
        accept(
            &orch,
            &removal.id,
            removal.revision,
            removal.facts.as_ref().unwrap().version,
            &principal,
            &appearance,
        )
        .await,
    )
    .unwrap();
    dispatch_accepted(&orch, &approved.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let saved = cairn_config::storage::load_saved_storage(&orch.config_dir)
        .settings
        .unwrap();
    assert!(saved.destinations(&saved.backend).is_empty());
    assert_eq!(std::fs::read(snapshot).unwrap(), b"snapshot");
    assert!(marker.is_file());
}

#[tokio::test]
async fn request_done_by_its_own_attempt_records_that_attempt_as_its_fulfillment() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "first").await;
    file_rebuild(&orch, "thread-run", "second").await;
    let card = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(card.requesters.len(), 2);
    let accepted = accept_card(&orch, &card).await.unwrap();
    dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
        .await
        .unwrap();
    let context = consumer.context();
    context
        .report(
            &orch,
            "rebuild-done",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    let attempt = context.acceptance().attempt_id.clone();
    let done = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(done.state, RequestState::Done);
    assert_eq!(done.current_attempt.as_deref(), Some(attempt.as_str()));
    assert_eq!(done.fulfilled_by_attempt.as_deref(), Some(attempt.as_str()));
    assert!(done
        .requesters
        .iter()
        .filter(|c| c.active)
        .all(|c| c.satisfied_by_attempt.as_deref() == Some(attempt.as_str())));
}

async fn assert_gate(
    orch: &Orchestrator,
    request: &OperatorRequest,
    outcome: &str,
    satisfied: bool,
) {
    use crate::execution::gates::vocabulary::{GateContext, GateOutcome, GateVocabulary};
    let clause = std::collections::BTreeMap::from([
        ("fact".into(), json!("request")),
        ("request".into(), json!(request.uri)),
        ("outcome".into(), json!(outcome)),
    ]);
    let actual = GateVocabulary::default()
        .resolve(&GateContext::new(orch, now()), &clause)
        .await
        .unwrap();
    assert_eq!(
        actual == GateOutcome::Satisfied,
        satisfied,
        "{} {outcome}: {actual:?}",
        request.uri
    );
}

#[tokio::test]
async fn registered_consumer_cannot_be_replaced_by_another_adapter() {
    let orch = fixture().await;
    let first = register(&orch, RequestKind::Rebuild);
    assert!(orch
        .operator_requests
        .register(TestConsumer::new(RequestKind::Rebuild))
        .unwrap_err()
        .contains("already"));
    let resolved = orch.operator_requests.consumer("rebuild").unwrap();
    let first: Arc<dyn RequestConsumer> = first;
    assert!(Arc::ptr_eq(&first, &resolved));
}

#[tokio::test]
async fn agent_appearance_and_mismatched_operator_cannot_accept_or_decline() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "needs operator").await;
    let request = callback("run");
    let agent = cairn_core_base::run_context::authenticated_agent(&orch.db, &request)
        .await
        .unwrap();
    let (principal, appearance) = agent.appearance(1).unwrap();
    assert!(accept(
        &orch,
        &card.id,
        card.revision,
        card.facts.as_ref().unwrap().version,
        &principal,
        &appearance
    )
    .await
    .is_err());
    assert!(decline(
        &orch,
        &card.id,
        card.revision,
        "agent decision",
        &principal,
        &appearance
    )
    .await
    .is_err());
    let (_, appearance) = operator();
    let other = PrincipalRef::Machine {
        device_id: "different-device".into(),
    };
    assert!(accept(
        &orch,
        &card.id,
        card.revision,
        card.facts.as_ref().unwrap().version,
        &other,
        &appearance
    )
    .await
    .is_err());
    let unchanged = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(unchanged.state, RequestState::Open);
    assert!(unchanged.attempts.is_empty());
}

#[tokio::test]
async fn malformed_requests_refuse_before_persisting_intent() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    register(&orch, RequestKind::LiftDrain);
    for ask in [
        input(RequestKind::Rebuild, None, " "),
        input(RequestKind::Rebuild, Some("sm"), "invalid rebuild target"),
    ] {
        assert!(file(&orch, &callback("run"), ask).await.is_err());
    }
    let mut wrong_requirements = input(
        RequestKind::LiftDrain,
        Some("cairn://executors/machine"),
        "wrong requirements",
    );
    wrong_requirements.requirements.commits.push(commit('a'));
    assert!(file(&orch, &callback("run"), wrong_requirements)
        .await
        .is_err());
    let mut wrong_waiting = input(RequestKind::Rebuild, None, "invalid wait");
    wrong_waiting.waiting.push("cairn://requests/other".into());
    assert!(file(&orch, &callback("run"), wrong_waiting).await.is_err());
    assert!(list(&orch, RequestFilter::default(), None)
        .await
        .unwrap()
        .is_empty());
}

async fn dispatch_intent_pending(orch: &Orchestrator, event: &str) -> bool {
    store::pending_outbox(&orch.db.local, 200)
        .await
        .unwrap()
        .iter()
        .any(|i| {
            i.kind == "dispatch"
                && i.payload
                    .get("authorization_event_id")
                    .and_then(Value::as_str)
                    == Some(event)
        })
}

#[tokio::test]
async fn delivery_acknowledges_terminal_report_after_crash_without_redispatch() {
    for outcome in [RequestAttemptOutcome::Done, RequestAttemptOutcome::Failed] {
        let orch = fixture().await;
        sql(
            &orch,
            "UPDATE issues SET parent_thread_id=NULL WHERE id='issue'",
        )
        .await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let card = file_rebuild(&orch, "run", "recover report-before-ack").await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let event = &accepted.attempts[0].authorization_event_id;
        dispatch_accepted(&orch, event).await.unwrap();
        consumer
            .context()
            .report(&orch, "terminal-before-ack", report(outcome, true, true))
            .await
            .unwrap();
        assert!(dispatch_intent_pending(&orch, event).await);
        delivery::drain_once(&orch).await.unwrap();
        assert!(!dispatch_intent_pending(&orch, event).await);
        delivery::drain_once(&orch).await.unwrap();
        assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    }
}

#[tokio::test]
async fn delivery_keeps_claimed_or_unsettled_dispatch_intent_without_relaunch() {
    let orch = fixture().await;
    sql(
        &orch,
        "UPDATE issues SET parent_thread_id=NULL WHERE id='issue'",
    )
    .await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "unsettled claim").await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    let event = &accepted.attempts[0].authorization_event_id;
    dispatch_accepted(&orch, event).await.unwrap();
    delivery::drain_once(&orch).await.unwrap();
    assert!(dispatch_intent_pending(&orch, event).await);
    assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    consumer
        .context()
        .report(
            &orch,
            "unsettled",
            report(RequestAttemptOutcome::Inconclusive, true, false),
        )
        .await
        .unwrap();
    delivery::drain_once(&orch).await.unwrap();
    assert!(dispatch_intent_pending(&orch, event).await);
    assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
}

#[tokio::test]
async fn identical_bare_rebuild_refiling_preserves_original_commit_after_main_advances() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let first = file_rebuild(&orch, "run", "same bare ask").await;
    {
        let mut facts = consumer.facts.lock().unwrap();
        facts.main_commit = Some(commit('c'));
        facts.candidate_commit = Some(commit('c'));
    }
    let duplicate = file_rebuild(&orch, "run", "same bare ask").await;
    assert_eq!(first.id, duplicate.id);
    assert_eq!(duplicate.requesters.len(), 1);
    assert_eq!(
        duplicate.requesters[0].requirements.commits,
        vec![commit('b')]
    );
    let distinct = file_rebuild(&orch, "run", "new bare ask").await;
    assert_eq!(distinct.requesters.len(), 2);
    assert_eq!(
        distinct
            .requesters
            .iter()
            .find(|r| r.rationale == "new bare ask")
            .unwrap()
            .requirements
            .commits,
        vec![commit('c')]
    );
}

#[tokio::test]
async fn consumer_failure_secrets_are_scrubbed_before_outbox_and_request_report_persistence() {
    use crate::security::{
        registry as secrets, SecretCategory, SecretId, SecretMaterial, REDACTED,
    };
    const SECRET: &str = "request-test-Zx91Qw82Lm-secret-value";
    let _guard = secrets::registry()
        .register(
            SecretId::new("operator-request-failure-test"),
            SecretCategory::ProviderKey,
            "test-only failed consumer",
            SecretMaterial::from_string(SECRET.into()),
        )
        .unwrap();
    let orch = fixture().await;
    sql(
        &orch,
        "UPDATE issues SET parent_thread_id=NULL WHERE id='issue'",
    )
    .await;
    let consumer = register(&orch, RequestKind::Rebuild);
    consumer.facts.lock().unwrap().document = json!({"diagnostic":SECRET});
    let card = file_rebuild(&orch, "run", &format!("request with credential {SECRET}")).await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    let event = &accepted.attempts[0].authorization_event_id;
    let intent = store::pending_outbox(&orch.db.local, 200)
        .await
        .unwrap()
        .into_iter()
        .find(|i| {
            i.kind == "dispatch"
                && i.payload
                    .get("authorization_event_id")
                    .and_then(Value::as_str)
                    == Some(event)
        })
        .unwrap();
    *consumer.dispatch_error.lock().unwrap() = Some(format!("physical launch failed: {SECRET}"));
    delivery::drain_once(&orch).await.unwrap();
    let error = orch
        .db
        .local
        .query_opt_text(
            "SELECT last_error FROM request_outbox WHERE id=?1",
            (intent.id,),
        )
        .await
        .unwrap()
        .unwrap();
    assert!(!error.contains(SECRET));
    assert!(error.contains(REDACTED));
    let failed = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(failed.state, RequestState::Failed);
    assert_eq!(
        failed.attempts[0].outcome,
        Some(RequestAttemptOutcome::Inconclusive)
    );
    assert!(failed
        .report
        .as_ref()
        .unwrap()
        .to_string()
        .contains(REDACTED));
    assert!(!serde_json::to_string(&failed).unwrap().contains(SECRET));
    assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    assert!(dispatch_intent_pending(&orch, event).await);
}

#[tokio::test]
async fn durable_context_recovery_requires_exact_registered_consumer_and_unresolved_claim() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "recover persisted claim").await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    let event = accepted.attempts[0].authorization_event_id.clone();
    let intended = accepted.attempts[0].acceptance.clone();
    assert!(
        recover_claimed_request(&orch, &event, &intended, consumer.clone())
            .await
            .is_err()
    );
    dispatch_accepted(&orch, &event).await.unwrap();
    let original = consumer.context();
    drop(original);
    consumer.contexts.lock().unwrap().clear();
    assert!(
        recover_claimed_request(&orch, "no-record", &intended, consumer.clone())
            .await
            .is_err()
    );
    assert!(recover_claimed_request(
        &orch,
        &event,
        &intended,
        TestConsumer::new(RequestKind::Rebuild)
    )
    .await
    .is_err());
    assert!(recover_claimed_request(
        &orch,
        &event,
        &intended,
        TestConsumer::new(RequestKind::LiftDrain)
    )
    .await
    .is_err());
    for field in [
        "commit",
        "membership",
        "facts",
        "actor",
        "install",
        "target",
        "kind",
    ] {
        let mut wrong = intended.clone();
        match field {
            "commit" => wrong.candidate_commit = Some(commit('c')),
            "membership" => wrong.request_ids.push("other-request".into()),
            "facts" => wrong.facts_version += 1,
            "actor" => wrong.actor_id = "other.actor".into(),
            "install" => wrong.install_id = "other-install".into(),
            "target" => wrong.target = Some("2.0.0".into()),
            "kind" => wrong.kind = RequestKind::LiftDrain,
            _ => unreachable!(),
        }
        assert!(
            recover_claimed_request(&orch, &event, &wrong, consumer.clone())
                .await
                .is_err(),
            "{field}"
        );
    }
    let recovered = recover_claimed_request(&orch, &event, &intended, consumer.clone())
        .await
        .unwrap();
    recovered.recheck_for(&orch, &intended).await.unwrap();
    recovered
        .report(
            &orch,
            "recovered-done",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    assert_eq!(
        get(&orch, &card.id).await.unwrap().unwrap().state,
        RequestState::Done
    );
    drop(recovered);
    let terminal = recover_claimed_request(&orch, &event, &intended, consumer.clone())
        .await
        .unwrap();
    assert!(terminal.recheck_for(&orch, &intended).await.is_err());
    terminal
        .report(
            &orch,
            "recovered-done",
            report(RequestAttemptOutcome::Done, true, true),
        )
        .await
        .unwrap();
    assert!(terminal
        .report(
            &orch,
            "new-terminal-receipt",
            report(RequestAttemptOutcome::Done, true, true)
        )
        .await
        .is_err());
    let mut changed = report(RequestAttemptOutcome::Done, true, true);
    changed.document = json!({"verified":true, "changed":true});
    assert!(terminal
        .report(&orch, "recovered-done", changed)
        .await
        .is_err());
    assert!(
        consumer.contexts.lock().unwrap().is_empty(),
        "recovery never dispatches another physical actor"
    );
}

#[tokio::test]
async fn recovered_unsettled_failure_can_settle_but_cannot_restore_live_effects() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "run", "recover failed rebuild").await;
    let accepted = accept_card(&orch, &card).await.unwrap();
    let event = accepted.attempts[0].authorization_event_id.clone();
    let intended = accepted.attempts[0].acceptance.clone();
    dispatch_accepted(&orch, &event).await.unwrap();
    let original = consumer.context();
    original
        .report(
            &orch,
            "unknown-consumer",
            report(RequestAttemptOutcome::Inconclusive, true, false),
        )
        .await
        .unwrap();
    drop(original);
    consumer.contexts.lock().unwrap().clear();
    let recovered = recover_claimed_request(&orch, &event, &intended, consumer.clone())
        .await
        .unwrap();
    assert!(recovered.recheck_for(&orch, &intended).await.is_err());
    assert!(recovered
        .report(
            &orch,
            "forbidden-failed-to-done",
            report(RequestAttemptOutcome::Done, true, true)
        )
        .await
        .is_err());
    recovered
        .report(
            &orch,
            "recovered-positive-settlement",
            report(RequestAttemptOutcome::Failed, true, true),
        )
        .await
        .unwrap();
    let reopened = get(&orch, &card.id).await.unwrap().unwrap();
    assert_eq!(reopened.state, RequestState::Open);
    assert_gate(&orch, &reopened, "accepted", true).await;
    assert_gate(&orch, &reopened, "done", false).await;
    drop(recovered);
    let terminal = recover_claimed_request(&orch, &event, &intended, consumer.clone())
        .await
        .unwrap();
    assert!(terminal.recheck_for(&orch, &intended).await.is_err());
    terminal
        .report(
            &orch,
            "recovered-positive-settlement",
            report(RequestAttemptOutcome::Failed, true, true),
        )
        .await
        .unwrap();
    assert!(terminal
        .report(
            &orch,
            "new-failure-receipt",
            report(RequestAttemptOutcome::Failed, true, true)
        )
        .await
        .is_err());
    let mut changed = report(RequestAttemptOutcome::Failed, true, true);
    changed.document = json!({"verified":true, "changed":true});
    assert!(terminal
        .report(&orch, "recovered-positive-settlement", changed)
        .await
        .is_err());
    assert!(consumer.contexts.lock().unwrap().is_empty());
}

#[tokio::test]
async fn delegated_filing_reference_reaches_owning_thread_and_replay_does_not_retarget_new_run() {
    let orch = fixture().await;
    register(&orch, RequestKind::Rebuild);
    let card = file_rebuild(&orch, "child-run", "delegated request reference").await;
    let reference = store::pending_outbox(&orch.db.local, 200)
        .await
        .unwrap()
        .into_iter()
        .find(|i| i.kind == "reference" && i.request_id == card.id)
        .unwrap();
    delivery::drain_once(&orch).await.unwrap();
    let refs: Vec<(String, String)> = orch
        .db
        .local
        .query_all(
            "SELECT run_id,data FROM events WHERE event_type='request_reference' ORDER BY id"
                .to_string(),
            (),
            |row| Ok((row.text(0)?, row.text(1)?)),
        )
        .await
        .unwrap();
    assert_eq!(refs.len(), 1);
    assert_eq!(refs[0].0, "thread-run");
    assert!(refs[0].1.contains(&card.uri));
    sql(&orch, "INSERT INTO runs(id,project_id,job_id,status,created_at,updated_at,start_mode) VALUES('new-thread-run','project','thread-job','live',2,2,'resume')").await;
    orch.db
        .local
        .execute(
            "UPDATE request_outbox SET delivered_at=NULL WHERE id=?1",
            (reference.id,),
        )
        .await
        .unwrap();
    delivery::drain_once(&orch).await.unwrap();
    let refs: Vec<String> = orch
        .db
        .local
        .query_all(
            "SELECT run_id FROM events WHERE event_type='request_reference' ORDER BY id"
                .to_string(),
            (),
            |row| row.text(0),
        )
        .await
        .unwrap();
    assert_eq!(
        refs,
        vec!["thread-run"],
        "receipt replay preserves original destination across thread run rotation"
    );
}

#[tokio::test]
async fn explicit_refresh_replaces_actor_facts_without_join_and_invalidates_old_display() {
    let orch = fixture().await;
    let consumer = register(&orch, RequestKind::Rebuild);
    let shown = file_rebuild(&orch, "run", "refresh candidate").await;
    let shown_facts = shown.facts.as_ref().unwrap();
    {
        let mut facts = consumer.facts.lock().unwrap();
        facts.main_commit = Some(commit('c'));
        facts.candidate_commit = Some(commit('c'));
        facts.running_version = Some("1.2.9".into());
    }
    let unchanged = get(&orch, &shown.id).await.unwrap().unwrap();
    assert_eq!(unchanged.revision, shown.revision);
    assert_eq!(unchanged.facts.as_ref().unwrap(), shown_facts);
    let refreshed = refresh(&orch, &shown.id).await.unwrap().unwrap();
    assert_eq!(refreshed.revision, shown.revision);
    assert!(refreshed.facts.as_ref().unwrap().version > shown_facts.version);
    assert_eq!(
        refreshed.facts.as_ref().unwrap().document["runningVersion"],
        "1.2.9"
    );
    let error = accept_card(&orch, &shown).await.unwrap_err();
    assert!(
        error.starts_with("changed:") && error.contains(&commit('c')),
        "{error}"
    );
    let accepted = accept_card(&orch, &refreshed).await.unwrap();
    assert_eq!(
        accepted.attempts[0].acceptance.candidate_commit.as_deref(),
        Some(commit('c').as_str())
    );
    consumer.facts.lock().unwrap().candidate_commit = Some(commit('a'));
    let still_accepted = refresh(&orch, &accepted.id).await.unwrap().unwrap();
    assert_eq!(still_accepted.state, RequestState::Accepted);
    assert_eq!(still_accepted.facts, accepted.facts);
    assert_eq!(still_accepted.attempts, accepted.attempts);
}

mod production_lift_drain {
    use super::*;
    use crate::fleet::lift_drain::LiftDrainConsumer;
    use cairn_config::drain::{DrainOwner, LiftApplication};
    use cairn_config::fleet::{RemoteExecutorConfig, RemotePlatform};

    const URI: &str = "cairn://executors/machine-a";
    const ID: &str = "machine-id";

    fn human(subject: &str) -> PrincipalRef {
        PrincipalRef::Human {
            issuer: "test".into(),
            subject: subject.into(),
            organization: None,
        }
    }

    fn remote(name: &str) -> RemoteExecutorConfig {
        RemoteExecutorConfig {
            host: "machine-a.local".into(),
            ssh_user: "dev".into(),
            platform: RemotePlatform::LinuxX86_64,
            binary_path: "/home/dev/.local/bin/cairn-executor".into(),
            cairn_home: "/home/dev/.cairn-executor".into(),
            executor_id: ID.into(),
            device_id: "machine-device".into(),
            display_name: name.into(),
            project_ids: vec![],
            bootstrapped_at_unix_ms: None,
            legacy_retired_at_unix_ms: None,
            legacy_tunnel_port: None,
            extra_ssh_args: vec![],
        }
    }

    async fn installed(with_thread: bool) -> (Orchestrator, Arc<LiftDrainConsumer>) {
        let orch = fixture().await;
        let consumer = LiftDrainConsumer::new();
        orch.operator_requests.register(consumer.clone()).unwrap();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .remote_executors
                .insert(ID.into(), remote("machine-a"));
            config
                .drains
                .impose_operator(ID, &human("operator"), "maintenance", &[], 1)?;
            if with_thread {
                config
                    .drains
                    .impose_thread(ID, "thread-a", &human("thread"), "hold", &[], 2)?;
            }
            Ok(())
        })
        .unwrap();
        (orch, consumer)
    }

    fn standing(orch: &Orchestrator) -> Vec<DrainOwner> {
        cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .records(ID)
            .into_iter()
            .map(|record| record.owner)
            .collect()
    }

    async fn file_lift(orch: &Orchestrator) -> OperatorRequest {
        file(
            orch,
            &callback("run"),
            input(RequestKind::LiftDrain, Some(URI), "resume"),
        )
        .await
        .unwrap()
        .request
    }

    async fn state(orch: &Orchestrator, id: &str) -> OperatorRequest {
        get(orch, id).await.unwrap().unwrap()
    }

    fn accepted_attempt(request: &OperatorRequest) -> &cairn_common::requests::RequestAttempt {
        let id = request
            .current_attempt
            .as_ref()
            .expect("current accepted attempt");
        let attempt = request
            .attempts
            .iter()
            .find(|attempt| &attempt.id == id)
            .unwrap();
        assert_eq!(attempt.state, RequestState::Accepted);
        attempt
    }

    async fn claim(orch: &Orchestrator, accepted: &OperatorRequest) -> LiftApplication {
        claim_at(orch, accepted, now()).await
    }

    async fn claim_at(orch: &Orchestrator, accepted: &OperatorRequest, at: i64) -> LiftApplication {
        let attempt = &accepted.attempts[0];
        let drain = attempt.acceptance.drain.clone().unwrap();
        cairn_db::storage::requests::claim_request(
            &orch.db.local,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            "claim-crash",
            at,
        )
        .await
        .unwrap();
        LiftApplication {
            install_id: attempt.acceptance.install_id.clone(),
            workspace_id: attempt.acceptance.workspace_id.clone(),
            authorization_event_id: attempt.authorization_event_id.clone(),
            attempt_id: attempt.acceptance.attempt_id.clone(),
            claim_id: "claim-crash".into(),
            actor: "execution.fleet".into(),
            kind: "lift_drain".into(),
            executor_id: drain.executor_id,
            drain_key: drain.drain_key,
            accepted_owner: DrainOwner::Operator,
            operator_generation: drain.generation,
            machine_revision: drain.machine_revision,
            report_id: format!("lift-drain:{}", attempt.acceptance.attempt_id),
        }
    }

    #[tokio::test]
    async fn the_installed_adapter_makes_lift_drain_live_and_clears_only_the_operator_record() {
        let (orch, _) = installed(true).await;
        assert!(orch
            .operator_requests
            .unavailable_reason("lift_drain")
            .is_none());
        let card = file_lift(&orch).await;
        let facts = card.facts.as_ref().unwrap();
        assert_eq!(
            facts.document["document"]["owners"]
                .as_array()
                .unwrap()
                .len(),
            2
        );
        let accepted = accept_card(&orch, &card).await.unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        assert_eq!(
            standing(&orch),
            vec![DrainOwner::Thread {
                thread_id: "thread-a".into()
            }]
        );
        assert!(
            orch.fleet.is_drained(ID),
            "another owner still closes admission"
        );
        let done = state(&orch, &card.id).await;
        assert_eq!(done.state, RequestState::Done);
        let body = serde_json::to_string(&done).unwrap();
        assert!(
            body.contains("CLOSED") && body.contains("thread:thread-a"),
            "{body}"
        );
    }

    #[tokio::test]
    async fn a_direct_own_lift_declines_open_cards_for_that_machine_only() {
        let orch = fixture().await;
        orch.operator_requests
            .register(LiftDrainConsumer::new())
            .unwrap();
        let (principal, appearance) = operator();
        let other = RemoteExecutorConfig {
            executor_id: "machine-b-id".into(),
            device_id: "machine-b-device".into(),
            host: "machine-b.local".into(),
            ..remote("machine-b")
        };
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .remote_executors
                .insert(ID.into(), remote("machine-a"));
            config
                .remote_executors
                .insert("machine-b-id".into(), other.clone());
            for id in [ID, "machine-b-id"] {
                config
                    .drains
                    .impose_operator(id, &principal, "maintenance", &[], 1)?;
            }
            Ok(())
        })
        .unwrap();
        let card = file_lift(&orch).await;
        let elsewhere = file(
            &orch,
            &callback("run"),
            input(
                RequestKind::LiftDrain,
                Some("cairn://executors/machine-b"),
                "resume b",
            ),
        )
        .await
        .unwrap()
        .request;
        let generation = cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .records(ID)[0]
            .generation;
        let actor = crate::fleet::management::ProvenOperator::from_appearance(appearance).unwrap();
        crate::fleet::management::set_operator_drain(
            &orch,
            "machine-a",
            false,
            None,
            Some(generation),
            &actor,
        )
        .await
        .unwrap();
        assert!(standing(&orch).is_empty());
        let declined = state(&orch, &card.id).await;
        assert_eq!(declined.state, RequestState::Declined);
        let body = serde_json::to_string(&declined.report).unwrap();
        assert!(body.contains("lifted this drain directly"), "{body}");
        assert_eq!(state(&orch, &elsewhere.id).await.state, RequestState::Open);
    }

    #[tokio::test]
    async fn moot_cleanup_spares_a_card_refreshed_onto_a_replacement_drain() {
        let orch = fixture().await;
        orch.operator_requests
            .register(LiftDrainConsumer::new())
            .unwrap();
        let (principal, appearance) = operator();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .remote_executors
                .insert(ID.into(), remote("machine-a"));
            config
                .drains
                .impose_operator(ID, &principal, "maintenance", &[], 1)
                .map(|_| ())
        })
        .unwrap();
        let card = file_lift(&orch).await;
        let lifted = cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .records(ID)[0]
            .generation;
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config.drains.clear_own_operator(ID, &principal, lifted)?;
            config
                .drains
                .impose_operator(ID, &principal, "replacement", &[], 2)
                .map(|_| ())
        })
        .unwrap();
        let stale_facts = card.facts.as_ref().unwrap().version;
        let refreshed = refresh(&orch, &card.id).await.unwrap().unwrap();
        assert_ne!(refreshed.facts.as_ref().unwrap().version, stale_facts);
        let actor =
            crate::fleet::management::ProvenOperator::from_appearance(appearance.clone()).unwrap();
        crate::fleet::management::settle_moot_lift_requests(&orch, ID, lifted, &actor).await;
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Open);
        assert!(decline_at_facts(
            &orch,
            &card.id,
            refreshed.revision,
            stale_facts,
            "moot",
            &principal,
            &appearance,
        )
        .await
        .unwrap_err()
        .contains("facts changed"));
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Open);
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
    }

    #[tokio::test]
    async fn filing_without_an_operator_record_refuses_by_name() {
        let (orch, _) = installed(false).await;
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config.drains.clear_thread(ID, "none").map(|_| ())?;
            let revision = config.drains.machine_revision(ID);
            assert!(revision > 0);
            Ok(())
        })
        .unwrap();
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let error = file(
            &orch,
            &callback("run"),
            input(RequestKind::LiftDrain, Some(URI), "again"),
        )
        .await
        .unwrap_err();
        assert!(error.contains("no operator-owned drain"), "{error}");
    }

    #[tokio::test]
    async fn another_owners_change_spends_the_attempt_and_clears_nothing() {
        let (orch, _) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .drains
                .impose_thread(ID, "thread-b", &human("thread"), "new hold", &[], 5)
                .map(|_| ())
        })
        .unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        assert_eq!(standing(&orch).len(), 2);
        assert!(standing(&orch).contains(&DrainOwner::Operator));
        let reopened = state(&orch, &card.id).await;
        assert_eq!(reopened.state, RequestState::Open);
        let again = accept_card(&orch, &reopened).await.unwrap();
        assert_ne!(
            accepted_attempt(&again).acceptance.attempt_id,
            accepted.attempts[0].acceptance.attempt_id
        );
    }

    #[tokio::test]
    async fn another_owners_hold_since_the_card_answers_changed_and_the_next_press_accepts() {
        let (orch, _) = installed(false).await;
        let card = file_lift(&orch).await;
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .drains
                .impose_thread(ID, "thread-b", &human("thread"), "new hold", &[], 5)
                .map(|_| ())
        })
        .unwrap();
        let error = accept_card(&orch, &card).await.unwrap_err();
        assert!(
            error.starts_with("changed:") && error.contains("thread-b"),
            "{error}"
        );
        assert!(!error.contains("refresh"), "{error}");
        let current = state(&orch, &card.id).await;
        assert!(current.attempts.is_empty());
        accept_card(&orch, &current).await.unwrap();
    }

    #[tokio::test]
    async fn a_rename_after_acceptance_still_lifts_the_same_machine() {
        let (orch, _) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .remote_executors
                .insert(ID.into(), remote("machine-renamed"));
            Ok(())
        })
        .unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        assert!(standing(&orch).is_empty());
    }

    #[tokio::test]
    async fn crash_before_the_claim_leaves_the_drain_and_recovery_is_a_no_op() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        consumer.recover(&orch).await.unwrap();
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Accepted);
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        assert!(standing(&orch).is_empty());
    }

    #[tokio::test]
    async fn crash_after_atomic_replacement_before_publication_reconciles_the_receipt() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let application = claim(&orch, &accepted).await;
        cairn_config::settings::mutate_fleet(
            &orch.config_dir,
            |config| config.drains.apply_lift(application.clone()),
            |_| {},
        )
        .unwrap();
        assert!(
            orch.fleet.is_drained(ID),
            "live state still shows the old drain"
        );
        consumer.recover(&orch).await.unwrap();
        assert!(
            !orch.fleet.is_drained(ID),
            "recovery published the current config"
        );
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
    }

    #[tokio::test]
    async fn crash_after_publication_before_report_never_clears_a_newer_drain() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let application = claim(&orch, &accepted).await;
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config.drains.apply_lift(application.clone()).map(|_| ())
        })
        .unwrap();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .drains
                .impose_operator(ID, &human("operator"), "second maintenance", &[], 9)
                .map(|_| ())
        })
        .unwrap();
        consumer.recover(&orch).await.unwrap();
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
        consumer.recover(&orch).await.unwrap();
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
    }

    #[tokio::test]
    async fn real_atomic_replace_failure_has_no_effect_and_requires_fresh_acceptance() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let application = claim(&orch, &accepted).await;
        let path = cairn_config::settings::get_settings_path(&orch.config_dir);
        let backup = orch.config_dir.join("settings.backup");
        let bytes = std::fs::read(&path).unwrap();
        let before = cairn_config::settings::read_fleet_strict(&orch.config_dir).unwrap();

        let result = crate::fleet::management::mutate_fleet(&orch, |config| {
            let receipt = config.drains.apply_lift(application.clone())?;
            std::fs::rename(&path, &backup).unwrap();
            std::fs::create_dir(&path).unwrap();
            Ok(receipt)
        });
        std::fs::remove_dir(&path).unwrap();
        std::fs::rename(&backup, &path).unwrap();
        let error = result.unwrap_err();
        assert!(error.contains("Failed to replace settings file"), "{error}");
        assert_eq!(std::fs::read(&path).unwrap(), bytes);
        assert_eq!(
            cairn_config::settings::read_fleet_strict(&orch.config_dir)
                .unwrap()
                .drains,
            before.drains
        );
        assert!(orch.fleet.is_drained(ID), "failed clear must not publish");
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Acting);

        consumer.recover(&orch).await.unwrap();
        let reopened = state(&orch, &card.id).await;
        assert_eq!(reopened.state, RequestState::Open);
        assert_eq!(
            reopened.attempts[0].outcome,
            Some(RequestAttemptOutcome::Failed)
        );
        assert!(serde_json::to_string(&reopened.attempts[0].report)
            .unwrap()
            .contains("no_effect"));
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
        assert!(cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .lift_receipts()
            .is_empty());
        assert!(
            dispatch_accepted(&orch, &application.authorization_event_id)
                .await
                .is_err()
        );

        let fresh = accept_card(&orch, &reopened).await.unwrap();
        let attempt = accepted_attempt(&fresh);
        assert_ne!(attempt.id, application.attempt_id);
        dispatch_accepted(&orch, &attempt.authorization_event_id)
            .await
            .unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
        let committed = cairn_config::settings::read_fleet_strict(&orch.config_dir).unwrap();
        assert!(committed.drains.records(ID).is_empty());
        assert_eq!(committed.drains.lift_receipts().len(), 1);
        assert!(!committed
            .drains
            .lift_receipts()
            .contains_key(&application.attempt_id));
        assert!(!orch.fleet.is_drained(ID));
    }

    #[tokio::test]
    async fn dispatch_cannot_claim_and_recovery_cannot_settle_while_shared_exclusion_is_held() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let gate = consumer.exclusion().await.unwrap();
        let event = &accepted.attempts[0].authorization_event_id;
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(100),
            dispatch_accepted(&orch, event)
        )
        .await
        .is_err());
        let waiting = state(&orch, &card.id).await;
        assert_eq!(waiting.state, RequestState::Accepted);
        assert!(waiting.attempts[0].claim_id.is_none());

        claim(&orch, &accepted).await;
        assert!(tokio::time::timeout(
            std::time::Duration::from_millis(100),
            consumer.recover(&orch)
        )
        .await
        .is_err());
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Acting);
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
        drop(gate);
        consumer.recover(&orch).await.unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Open);
    }

    #[tokio::test]
    async fn a_report_failure_after_committed_clear_remains_recoverable_without_another_effect() {
        let (orch, consumer) = installed(true).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let attempt = accepted_attempt(&accepted);
        orch.db
            .local
            .execute(
                "CREATE TRIGGER refuse_lift_report BEFORE INSERT ON request_report_receipts \
             WHEN NEW.id LIKE 'lift-drain:%' BEGIN SELECT RAISE(ABORT, 'report unavailable'); END",
                (),
            )
            .await
            .unwrap();

        let dispatched = dispatch_accepted(&orch, &attempt.authorization_event_id).await;
        let committed = cairn_config::settings::read_fleet_strict(&orch.config_dir).unwrap();
        let receipt = committed.drains.lift_receipts()[&attempt.id].clone();
        assert_eq!(receipt.outcome, cairn_config::drain::LiftOutcome::Cleared);
        assert_eq!(
            standing(&orch),
            vec![DrainOwner::Thread {
                thread_id: "thread-a".into()
            }]
        );
        assert_eq!(
            state(&orch, &card.id).await.state,
            RequestState::Acting,
            "a committed effect must remain reconcilable when reporting fails"
        );
        dispatched.unwrap();
        let unresolved = store::unresolved_claims(&orch.db.local, RequestKind::LiftDrain)
            .await
            .unwrap();
        assert_eq!(unresolved.len(), 1);
        assert_eq!(unresolved[0].acceptance.attempt_id, attempt.id);
        assert_eq!(unresolved[0].state, RequestState::Acting);

        orch.db
            .local
            .execute("DROP TRIGGER refuse_lift_report", ())
            .await
            .unwrap();
        crate::fleet::management::mutate_fleet(&orch, |config| {
            config
                .drains
                .impose_operator(ID, &human("operator"), "replacement", &[], 3)?;
            Ok(())
        })
        .unwrap();
        let replacement = cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains;
        consumer.recover(&orch).await.unwrap();
        consumer.recover(&orch).await.unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
        let after = cairn_config::settings::read_fleet_strict(&orch.config_dir).unwrap();
        assert_eq!(
            after.drains, replacement,
            "recovery reports evidence, never repeats the clear"
        );
        assert_eq!(after.drains.lift_receipts()[&attempt.id], receipt);
        assert!(
            store::unresolved_claims(&orch.db.local, RequestKind::LiftDrain)
                .await
                .unwrap()
                .is_empty()
        );
        let reports = orch
            .db
            .local
            .query_all(
                "SELECT id FROM request_report_receipts WHERE attempt_id=?1".to_string(),
                (attempt.id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(reports, vec![receipt.application.report_id]);
        let outbox = store::pending_outbox(&orch.db.local, 200).await.unwrap();
        assert_eq!(
            outbox
                .iter()
                .filter(|item| item.request_id == card.id
                    && item.kind == "changed"
                    && item.payload["state"] == "done")
                .count(),
            1
        );
    }

    #[tokio::test]
    async fn duplicate_dispatch_report_and_recovery_create_one_receipt_and_one_terminal_outbox_transition(
    ) {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let event = &accepted.attempts[0].authorization_event_id;
        dispatch_accepted(&orch, event).await.unwrap();
        let context = recover_claimed_request(
            &orch,
            event,
            &accepted.attempts[0].acceptance,
            consumer.clone(),
        )
        .await
        .unwrap();
        let receipt = cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .lift_receipts()[&accepted.attempts[0].id]
            .clone();
        let before = store::pending_outbox(&orch.db.local, 200).await.unwrap();
        let terminal_changes = before
            .iter()
            .filter(|item| {
                item.request_id == card.id
                    && item.kind == "changed"
                    && item.payload["state"] == "done"
            })
            .count();
        assert_eq!(terminal_changes, 1);
        let outbox_ids = before
            .iter()
            .map(|item| item.id.clone())
            .collect::<Vec<_>>();

        assert!(dispatch_accepted(&orch, event).await.is_err());
        context
            .report(
                &orch,
                &receipt.application.report_id,
                report(RequestAttemptOutcome::Done, true, true),
            )
            .await
            .unwrap();
        consumer.recover(&orch).await.unwrap();
        consumer.recover(&orch).await.unwrap();
        let after = store::pending_outbox(&orch.db.local, 200).await.unwrap();
        assert_eq!(
            after.iter().map(|item| item.id.clone()).collect::<Vec<_>>(),
            outbox_ids
        );
        let reports = orch
            .db
            .local
            .query_all(
                "SELECT id FROM request_report_receipts WHERE attempt_id=?1".to_string(),
                (accepted.attempts[0].id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(reports, vec![receipt.application.report_id.clone()]);
        let current = cairn_config::settings::read_fleet_strict(&orch.config_dir).unwrap();
        assert_eq!(current.drains.lift_receipts().len(), 1);
        assert_eq!(
            current.drains.lift_receipts()[&accepted.attempts[0].id],
            receipt
        );
        assert_eq!(current.drains.machine_revision(ID), receipt.after_revision);
        delivery::drain_once(&orch).await.unwrap();
        assert!(!dispatch_intent_pending(&orch, event).await);
        delivery::drain_once(&orch).await.unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
    }

    fn restart_at(
        orch: Orchestrator,
        consumer: Arc<LiftDrainConsumer>,
        boot_at: i64,
    ) -> (Orchestrator, Arc<LiftDrainConsumer>) {
        let db = orch.db.clone();
        let config_dir = orch.config_dir.clone();
        drop(consumer);
        drop(orch);
        let restarted = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .boot_at(boot_at)
        .build();
        assert_eq!(restarted.boot_at, boot_at);
        let consumer = LiftDrainConsumer::new();
        restarted
            .operator_requests
            .register(consumer.clone())
            .unwrap();
        (restarted, consumer)
    }

    #[tokio::test]
    async fn same_second_reconstructed_runner_recovers_receipt_and_no_receipt_claims() {
        for committed in [false, true] {
            let (orch, consumer) = installed(false).await;
            let card = file_lift(&orch).await;
            let accepted = accept_card(&orch, &card).await.unwrap();
            let second = accepted.attempts[0].acceptance.accepted_at;
            let application = claim_at(&orch, &accepted, second).await;
            if committed {
                cairn_config::settings::mutate_fleet(
                    &orch.config_dir,
                    |config| config.drains.apply_lift(application.clone()),
                    |_| {},
                )
                .unwrap();
            }
            let (restarted, consumer) = restart_at(orch, consumer, second);
            let persisted = store::get_attempt_by_event(
                &restarted.db.local,
                &application.authorization_event_id,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(persisted.updated_at, restarted.boot_at);
            assert_eq!(persisted.state, RequestState::Acting);

            consumer.recover(&restarted).await.unwrap();
            let recovered = state(&restarted, &card.id).await;
            let expected = if committed {
                RequestState::Done
            } else {
                RequestState::Open
            };
            assert_eq!(recovered.state, expected);
            assert_eq!(restarted.fleet.is_drained(ID), !committed);
            let config = cairn_config::settings::read_fleet_strict(&restarted.config_dir).unwrap();
            assert_eq!(config.drains.lift_receipts().len(), usize::from(committed));
            if !committed {
                assert_eq!(standing(&restarted), vec![DrainOwner::Operator]);
                assert_eq!(
                    recovered.attempts[0].outcome,
                    Some(RequestAttemptOutcome::Failed)
                );
                let fresh = accept_card(&restarted, &recovered).await.unwrap();
                let attempt = accepted_attempt(&fresh);
                assert_ne!(attempt.id, application.attempt_id);
                dispatch_accepted(&restarted, &attempt.authorization_event_id)
                    .await
                    .unwrap();
                assert_eq!(state(&restarted, &card.id).await.state, RequestState::Done);
            }
            consumer.recover(&restarted).await.unwrap();
            assert_eq!(state(&restarted, &card.id).await.state, RequestState::Done);
        }
    }

    #[tokio::test]
    async fn an_acceptance_before_the_boot_second_with_no_receipt_is_carried_and_completes() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let parent = accepted.attempts[0].clone();
        let boot = parent.acceptance.accepted_at + 1;
        claim_at(&orch, &accepted, boot).await;
        let (restarted, consumer) = restart_at(orch, consumer, boot);

        consumer.recover(&restarted).await.unwrap();
        let carried = state(&restarted, &card.id).await;
        assert_eq!(carried.state, RequestState::Accepted);
        assert_eq!(carried.attempts.len(), 2);
        let old = carried
            .attempts
            .iter()
            .find(|attempt| attempt.id == parent.id)
            .unwrap();
        assert_eq!(old.outcome, Some(RequestAttemptOutcome::Cancelled));
        let child = accepted_attempt(&carried).clone();
        assert_ne!(child.id, parent.id);
        assert_eq!(old.report.as_ref().unwrap()["carriedTo"], json!(child.id));
        let from = child.acceptance.carried_from.as_ref().unwrap();
        assert_eq!(from.parent_attempt_id, parent.id);
        assert_eq!(
            from.root_authorization_event_id,
            parent.authorization_event_id
        );
        assert_eq!(child.acceptance.appearance, parent.acceptance.appearance);
        assert_eq!(child.acceptance.accepted_at, parent.acceptance.accepted_at);
        assert!(restarted.fleet.is_drained(ID));
        assert_eq!(standing(&restarted), vec![DrainOwner::Operator]);
        let config = cairn_config::settings::read_fleet_strict(&restarted.config_dir).unwrap();
        assert!(config.drains.lift_receipts().is_empty());

        delivery::drain_once(&restarted).await.unwrap();
        let done = state(&restarted, &card.id).await;
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(done.attempts.len(), 2);
        assert!(!restarted.fleet.is_drained(ID));
        let config = cairn_config::settings::read_fleet_strict(&restarted.config_dir).unwrap();
        assert_eq!(
            config.drains.lift_receipts().keys().collect::<Vec<_>>(),
            vec![&child.id]
        );
        consumer.recover(&restarted).await.unwrap();
        assert_eq!(state(&restarted, &card.id).await.state, RequestState::Done);
    }

    #[tokio::test]
    async fn missing_machine_revision_in_attempt_or_authorization_journal_refuses_before_claim() {
        for location in ["journal", "attempt", "valid_control"] {
            let (orch, _) = installed(false).await;
            let card = file_lift(&orch).await;
            let accepted = accept_card(&orch, &card).await.unwrap();
            let original = &accepted.attempts[0];
            let mut envelope = original.acceptance.clone();
            envelope.cohort_id = format!("copied-cohort:{location}");
            envelope.attempt_id = format!("copied-attempt:{location}");
            let request_id = format!("copied-request:{location}");
            envelope.request_ids = vec![request_id.clone()];
            let event = format!("copied-event:{location}");
            let suffix = format!(":{location}");
            let valid = serde_json::to_string(&envelope).unwrap();
            let mut missing = serde_json::to_value(&envelope).unwrap();
            missing["drain"]
                .as_object_mut()
                .unwrap()
                .remove("machine_revision");
            serde_json::from_value::<RequestAcceptance>(missing.clone()).unwrap_err();
            let path = cairn_config::settings::get_settings_path(&orch.config_dir);
            let bytes = std::fs::read(&path).unwrap();

            orch.db.local.execute(
                "INSERT INTO request_cohorts(id,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at) \
                 SELECT ?1,workspace_id,coalescing_key,kind,state,revision,created_at,updated_at FROM request_cohorts WHERE id=?2",
                (envelope.cohort_id.clone(), original.acceptance.cohort_id.clone()),
            ).await.unwrap();
            orch.db.local.execute(
                "INSERT INTO requests(id,workspace_id,kind,target,target_identity,coalescing_key,cohort_id,state,revision,created_at,updated_at,current_attempt) \
                 SELECT ?1,workspace_id,kind,target,target_identity,coalescing_key,?2,state,revision,created_at,updated_at,?3 FROM requests WHERE id=?4",
                (request_id.clone(), envelope.cohort_id.clone(), envelope.attempt_id.clone(), card.id.clone()),
            ).await.unwrap();
            orch.db
                .local
                .execute(
                    "INSERT INTO request_cohort_members(cohort_id,request_id) VALUES(?1,?2)",
                    (envelope.cohort_id.clone(), request_id.clone()),
                )
                .await
                .unwrap();
            orch.db.local.execute(
                "INSERT INTO request_facts(cohort_id,version,revision,schema_version,observed_at,document_json) \
                 SELECT ?1,version,revision,schema_version,observed_at,document_json FROM request_facts WHERE cohort_id=?2",
                (envelope.cohort_id.clone(), original.acceptance.cohort_id.clone()),
            ).await.unwrap();
            orch.db.local.execute(
                "INSERT INTO request_requesters(id,request_id,origin_uri,run_id,principal_json,wake_destination,owner_uri,answered_by_call,rationale,requirements_json,minimum_target,normalized_target_json,filing_key,active,satisfied_by_attempt,created_at) \
                 SELECT id || ?1,?2,origin_uri,run_id,principal_json,wake_destination,owner_uri,answered_by_call,rationale,requirements_json,minimum_target,normalized_target_json,filing_key,active,satisfied_by_attempt,created_at FROM request_requesters WHERE request_id=?3",
                (suffix.clone(), request_id.clone(), card.id.clone()),
            ).await.unwrap();
            orch.db.local.execute(
                "INSERT INTO request_waiting(contribution_id,uri) SELECT contribution_id || ?1,uri FROM request_waiting \
                 WHERE contribution_id IN (SELECT id FROM request_requesters WHERE request_id=?2)",
                (suffix.clone(), card.id.clone()),
            ).await.unwrap();
            let uri = format!("cairn://requests/{request_id}");
            let scope = cairn_common::authorization::AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::Resource {
                    canonical_uri: uri.clone(),
                },
                cairn_common::authorization::AuthorityAction::Run,
            );
            let journal_json = if location == "journal" {
                missing.to_string()
            } else {
                valid.clone()
            };
            orch.db.local.execute(
                "INSERT INTO authorization_events(id,scope_key,place_kind,action,scope_json,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,run_id,request_uri,grant_id,decided_at,actor_principal_json,appearance_snapshot_json,request_acceptance_json) \
                 SELECT ?1,?2,place_kind,action,?3,mutation,summary,outcome,reason,principal_json,audience_json,workspace_id,run_id,?4,grant_id,decided_at,actor_principal_json,appearance_snapshot_json,?5 FROM authorization_events WHERE id=?6",
                (event.clone(), scope.shorthand(), serde_json::to_string(&scope).unwrap(), uri, journal_json, original.authorization_event_id.clone()),
            ).await.unwrap();
            let attempt_json = if location == "attempt" {
                missing.to_string()
            } else {
                valid
            };
            orch.db.local.execute(
                "INSERT INTO request_attempts(id,cohort_id,authorization_event_id,acceptance_json,state,updated_at) VALUES(?1,?2,?3,?4,'accepted',?5)",
                (envelope.attempt_id.clone(), envelope.cohort_id.clone(), event.clone(), attempt_json, original.updated_at),
            ).await.unwrap();
            let mut contributions = accepted.requesters.clone();
            for contribution in &mut contributions {
                contribution.id.push_str(&suffix);
                contribution.request_id = request_id.clone();
            }
            orch.db.local.execute(
                "INSERT INTO request_attempt_members(attempt_id,request_id,contributions_json) VALUES(?1,?2,?3)",
                (envelope.attempt_id.clone(), request_id.clone(), serde_json::to_string(&contributions).unwrap()),
            ).await.unwrap();

            let result = dispatch_accepted(&orch, &event).await;
            if location == "valid_control" {
                result.unwrap();
                assert_eq!(state(&orch, &request_id).await.state, RequestState::Done);
                assert!(standing(&orch).is_empty());
                continue;
            }
            let error = result.unwrap_err();
            assert!(error.contains("machine_revision"), "{location}: {error}");
            let unclaimed = orch
                .db
                .local
                .query_one(
                    "SELECT state,claim_id FROM request_attempts WHERE id=?1".to_string(),
                    (envelope.attempt_id.clone(),),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap();
            assert_eq!(unclaimed, ("accepted".into(), None), "{location}");
            let unchanged =
                store::get_attempt_by_event(&orch.db.local, &original.authorization_event_id)
                    .await
                    .unwrap()
                    .unwrap();
            assert_eq!(unchanged.state, RequestState::Accepted);
            assert!(unchanged.claim_id.is_none());
            assert_eq!(std::fs::read(&path).unwrap(), bytes);
            assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
            assert!(cairn_config::settings::read_fleet_strict(&orch.config_dir)
                .unwrap()
                .drains
                .lift_receipts()
                .is_empty());
            dispatch_accepted(&orch, &original.authorization_event_id)
                .await
                .unwrap();
            assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
        }
    }

    #[tokio::test]
    async fn production_dispatch_refuses_forged_identity_claim_and_every_frozen_drain_restriction()
    {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let event = &accepted.attempts[0].authorization_event_id;
        assert!(
            recover_claimed_request(
                &orch,
                event,
                &accepted.attempts[0].acceptance,
                consumer.clone(),
            )
            .await
            .is_err(),
            "an accepted but unclaimed act is not authority"
        );
        claim(&orch, &accepted).await;
        let context = recover_claimed_request(
            &orch,
            event,
            &accepted.attempts[0].acceptance,
            consumer.clone(),
        )
        .await
        .unwrap();
        context.recheck(&orch).await.unwrap();
        let path = cairn_config::settings::get_settings_path(&orch.config_dir);
        let bytes = std::fs::read(&path).unwrap();
        for field in [
            "event",
            "claim",
            "install",
            "workspace",
            "actor",
            "kind",
            "target",
            "identity",
            "executor",
            "key",
            "owner",
            "generation",
            "revision",
        ] {
            let mut forged = context.clone();
            match field {
                "event" => forged.event_id = "no-acceptance".into(),
                "claim" => forged.claim_id = "another-claim".into(),
                "install" => forged.acceptance.install_id = "another-install".into(),
                "workspace" => forged.acceptance.workspace_id = "another-workspace".into(),
                "actor" => forged.acceptance.actor_id = "another.actor".into(),
                "kind" => forged.acceptance.kind = RequestKind::Rebuild,
                "target" => forged.acceptance.target = Some("cairn://executors/other".into()),
                "identity" => forged.acceptance.target_identity = "other".into(),
                "executor" => {
                    forged.acceptance.drain.as_mut().unwrap().executor_id = "other".into()
                }
                "key" => forged.acceptance.drain.as_mut().unwrap().drain_key = "other".into(),
                "owner" => forged.acceptance.drain.as_mut().unwrap().owner = "thread:a".into(),
                "generation" => forged.acceptance.drain.as_mut().unwrap().generation += 1,
                "revision" => forged.acceptance.drain.as_mut().unwrap().machine_revision += 1,
                _ => unreachable!(),
            }
            assert!(consumer.dispatch(&orch, &forged).await.is_err(), "{field}");
            assert_eq!(std::fs::read(&path).unwrap(), bytes, "{field}");
            assert_eq!(
                state(&orch, &card.id).await.state,
                RequestState::Acting,
                "{field}"
            );
        }
        assert!(
            context
                .report(
                    &orch,
                    "forged-success",
                    report(RequestAttemptOutcome::Done, true, true),
                )
                .await
                .is_err(),
            "caller JSON cannot replace a missing config receipt"
        );
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
        assert!(cairn_config::settings::read_fleet_strict(&orch.config_dir)
            .unwrap()
            .drains
            .lift_receipts()
            .is_empty());
        consumer.recover(&orch).await.unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Open);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn recovery_cannot_settle_a_real_dispatch_paused_after_claim_before_effect() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel();
        let config_dir = orch.config_dir.clone();
        let blocker = tokio::task::spawn_blocking(move || {
            cairn_config::settings::mutate_fleet(
                &config_dir,
                |_| {
                    entered_tx.send(()).unwrap();
                    release_rx
                        .recv_timeout(std::time::Duration::from_secs(15))
                        .unwrap();
                    Ok(())
                },
                |_| {},
            )
        });
        entered_rx.await.unwrap();
        let dispatched_orch = orch.clone();
        let event = accepted.attempts[0].authorization_event_id.clone();
        let dispatch =
            cairn_common::task::spawn(
                async move { dispatch_accepted(&dispatched_orch, &event).await },
            );
        let acting = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                if state(&orch, &card.id).await.state == RequestState::Acting {
                    break;
                }
                tokio::task::yield_now().await;
            }
        })
        .await;
        let recovery = tokio::time::timeout(
            std::time::Duration::from_millis(100),
            consumer.recover(&orch),
        )
        .await;
        let during = state(&orch, &card.id).await;
        let still_drained = orch.fleet.is_drained(ID);
        release_tx.send(()).unwrap();
        blocker.await.unwrap().unwrap();
        dispatch.await.unwrap().unwrap();
        assert!(
            acting.is_ok(),
            "the real dispatch must reach its durable claim"
        );
        assert!(
            recovery.is_err(),
            "recovery cannot settle while the effect is in flight"
        );
        assert_eq!(during.state, RequestState::Acting);
        assert!(still_drained);
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Done);
        consumer.recover(&orch).await.unwrap();
        assert!(!orch.fleet.is_drained(ID));
        let reports = orch
            .db
            .local
            .query_all(
                "SELECT id FROM request_report_receipts WHERE attempt_id=?1".to_string(),
                (accepted.attempts[0].id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap();
        assert_eq!(reports.len(), 1);
    }

    #[tokio::test]
    async fn an_unreadable_settings_document_retains_the_claim_until_it_can_be_read() {
        let (orch, consumer) = installed(false).await;
        let card = file_lift(&orch).await;
        let accepted = accept_card(&orch, &card).await.unwrap();
        claim(&orch, &accepted).await;
        let path = cairn_config::settings::get_settings_path(&orch.config_dir);
        let good = std::fs::read_to_string(&path).unwrap();
        std::fs::write(&path, "buildSlots: [").unwrap();
        assert!(consumer.recover(&orch).await.is_err());
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Acting);
        std::fs::write(&path, good).unwrap();
        consumer.recover(&orch).await.unwrap();
        assert_eq!(state(&orch, &card.id).await.state, RequestState::Open);
        assert_eq!(standing(&orch), vec![DrainOwner::Operator]);
    }
}

mod fenced_command_acceptance {
    use super::*;
    use cairn_common::identity::DEVICE_OWNER_AUTHENTICATION_ISSUER;
    use cairn_common::requests::{ExecutorFloorWitness, FencedCommandAcceptance, FencedCommandAct};

    pub(super) fn act() -> FencedCommandAct {
        FencedCommandAct {
            executor_id: "exec-1".into(),
            device_id: "device-1".into(),
            project_id: "project".into(),
            branch: "agent/x".into(),
            commit: commit('a'),
            cwd: String::new(),
            command: "touch ~/probe".into(),
            timeout_ms: 60_000,
            node: "cairn://p/project/devops".into(),
            sandbox: None,
            declaration: None,
        }
    }

    pub(super) fn device_owner(verified_at_ms: i64) -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DeviceOwnerAuthentication,
            VerificationStatus::Verified,
            Some(DEVICE_OWNER_AUTHENTICATION_ISSUER.into()),
            None,
            None,
            Some(CredentialRef::new("desktop_operator_credential").unwrap()),
            VerificationStrength::new("device_owner_authentication").unwrap(),
            verified_at_ms,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::AuthenticatedDesktop,
            Address::Desktop {
                device_id: "test-device".into(),
            },
            verification,
            verified_at_ms,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        (principal, appearance)
    }

    async fn filed(orch: &Orchestrator) -> OperatorRequest {
        filed_with(orch, act()).await.0
    }

    pub(super) async fn filed_with(
        orch: &Orchestrator,
        act: FencedCommandAct,
    ) -> (OperatorRequest, Arc<TestConsumer>) {
        let consumer = register(orch, RequestKind::FencedCommand);
        *consumer.facts.lock().unwrap() = ActorFacts {
            upstream_contribution: None,
            upstream_contribution_open: None,
            document: json!({"source":"test-only physical evidence"}),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: None,
        };
        consumer.facts.lock().unwrap().fenced_command = Some(FencedCommandAcceptance {
            act: act.clone(),
            witness: ExecutorFloorWitness {
                connection_generation: 4,
                executor_build_id: "build-9".into(),
                boot_generation: "boot-1".into(),
                floor_fingerprint: "f".repeat(64),
                floor_measured_at_unix_ms: 1,
            },
            scratch_head: None,
        });
        let encoded = fenced_command::encode_act(&act).unwrap();
        let Origin {
            uri: origin_uri,
            home: wake_destination,
            owner: owner_uri,
            run_id,
            principal,
            ..
        } = origin(orch, &callback("run")).await.unwrap();
        let filing_generation = act.node.starts_with("cairn://p/project/1/").then_some(0);
        let filed = store::file_request_from_issue(
            &orch.db.local,
            &store::NormalizedRequest {
                workspace_id: crate::authorization::WORKSPACE_ID.into(),
                kind: RequestKind::FencedCommand,
                target: Some(encoded.clone()),
                target_identity: act.executor_id.clone(),
                coalescing_key: Some(fenced_command::coalescing_key(&encoded)),
                contribution: RequestContribution {
                    id: String::new(),
                    request_id: String::new(),
                    origin_uri,
                    run_id,
                    principal,
                    wake_destination,
                    owner_uri,
                    answered_by_call: false,
                    rationale: "probe".into(),
                    waiting: vec!["cairn://p/project/1".into()],
                    requirements: Default::default(),
                    minimum_target: None,
                    normalized_target: json!({"act": act}),
                    active: true,
                    satisfied_by_attempt: None,
                    withdrawal: None,
                    created_at: 0,
                    filer_appearance: None,
                },
            },
            filing_generation,
            now(),
        )
        .await
        .unwrap();
        refresh_facts(orch, &filed.request.id).await.unwrap();
        (
            get(orch, &filed.request.id).await.unwrap().unwrap(),
            consumer,
        )
    }

    #[tokio::test]
    async fn issue_resolution_edge_survives_reopen_before_request_reconciliation() {
        use crate::issues::crud;
        use crate::transitions::Resolution;

        let orch = fixture().await;
        let db = &orch.db.local;
        let mut act = act();
        act.node = "cairn://p/project/1/1/builder/task/child".into();
        let (card, _) = filed_with(&orch, act).await;
        {
            let _guard = crud::lock_resolution(db, "issue").await;
            crud::resolve_recording(
                db,
                orch.services.clock.as_ref(),
                "issue",
                Resolution::Merged,
                None,
                &orch.anon_device_manager.device_id(),
            )
            .await
            .unwrap();
        }
        crud::unresolve(db, orch.services.clock.as_ref(), "issue")
            .await
            .unwrap();
        assert_eq!(
            store::get_request(db, &card.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Open,
        );
        let result = accept_as(
            &orch,
            &card,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await;
        assert!(result.is_err(), "{result:?}");
        let refused = store::get_request(db, &card.id).await.unwrap().unwrap();
        assert_eq!(refused.state, RequestState::Failed);
        assert!(refused.attempts.is_empty());
        assert!(
            wait::render_outcome(&refused).contains("resolved before this request was accepted")
        );
    }

    async fn held_act(orch: &Orchestrator, repo: &std::path::Path) -> FencedCommandAct {
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(repo)
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-b", "main"]);
        git(&[
            "-c",
            "user.name=Cairn",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--allow-empty",
            "-m",
            "input",
        ]);
        orch.db
            .local
            .execute(
                "UPDATE projects SET repo_path=?1 WHERE id='project'",
                (repo.to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();
        crate::node_scratch::owner::open_for_owner(
            &orch.db.local,
            &crate::node_scratch::owner::ScratchOwner {
                job_id: "job".into(),
                uri: "cairn://p/project/1/1/builder".into(),
                project_id: "project".into(),
                thread_id: None,
                issue_id: Some("issue".into()),
            },
        )
        .await
        .unwrap();
        let mut act = act();
        act.node = "cairn://p/project/1/1/builder".into();
        act.commit = git(&["rev-parse", "HEAD"]);
        act
    }

    async fn second_card(
        orch: &Orchestrator,
        first: &OperatorRequest,
        act: &FencedCommandAct,
    ) -> OperatorRequest {
        let mut act = act.clone();
        act.command = "echo second".into();
        let target = fenced_command::encode_act(&act).unwrap();
        store::file_request_from_issue(
            &orch.db.local,
            &store::NormalizedRequest {
                workspace_id: first.workspace_id.clone(),
                kind: RequestKind::FencedCommand,
                target: Some(target.clone()),
                target_identity: act.executor_id.clone(),
                coalescing_key: Some(fenced_command::coalescing_key(&target)),
                contribution: first.requesters[0].clone(),
            },
            Some(0),
            now(),
        )
        .await
        .unwrap()
        .request
    }

    #[tokio::test]
    async fn a_deleted_filing_issue_settles_its_requests_and_maintenance_reclaims() {
        let orch = fixture().await;
        let db = &orch.db.local;
        let repo = tempfile::tempdir().unwrap();
        let act = held_act(&orch, repo.path()).await;
        let (accepted, _) = filed_with(&orch, act.clone()).await;
        let accepted = accept_as(
            &orch,
            &accepted,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        let attempt = accepted.attempts[0].id.clone();
        let open = second_card(&orch, &accepted, &act).await;

        crate::issues::crud::delete_db(db, "issue", &orch.anon_device_manager.device_id())
            .await
            .unwrap();

        for _ in 0..2 {
            let pending =
                crate::operator_requests::resolution::reconcile_pending(&orch, "project").await;
            assert_eq!(pending.reclaim_deferred, None, "maintenance reclaims");
            assert!(!pending.defers_scratch_of("cairn://p/project/1/1/builder"));
        }
        for card in [&accepted.id, &open.id] {
            let card = store::get_request(db, card).await.unwrap().unwrap();
            assert_eq!(card.state, RequestState::Failed);
            let report = card.report.as_ref().unwrap();
            assert_eq!(report["not_run_reason"], "filing_issue_deleted", "{report}");
        }
        assert!(!store::attempt_granted(db, &attempt).await.unwrap());
        assert!(
            !store::run_commit_is_held(db, &accepted.id, &attempt, &act.commit)
                .await
                .unwrap(),
            "the settled acceptance no longer holds its commit"
        );
    }

    #[tokio::test]
    async fn an_unreconcilable_request_defers_only_what_it_could_need() {
        let orch = fixture().await;
        let db = &orch.db.local;
        let repo = tempfile::tempdir().unwrap();
        let act = held_act(&orch, repo.path()).await;
        let (accepted, _) = filed_with(&orch, act.clone()).await;
        let accepted = accept_as(
            &orch,
            &accepted,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        second_card(&orch, &accepted, &act).await;
        db.execute(
            "UPDATE issues SET run_request_resolution_edges='not json' WHERE id='issue'",
            (),
        )
        .await
        .unwrap();

        let pending =
            crate::operator_requests::resolution::reconcile_pending(&orch, "project").await;
        assert_eq!(
            pending.reclaim_deferred, None,
            "the held acceptance's pin protects its commit; the open card has none"
        );
        assert!(pending.defers_scratch_of("cairn://p/project/1/1/builder"));
        assert!(pending.defers_scratch_of("cairn://p/project/1"));
        assert!(!pending.defers_scratch_of("cairn://p/project/10/1/builder"));
        assert!(!pending.defers_scratch_of("cairn://p/project/2/1/builder"));

        db.execute(
            "UPDATE request_attempts SET held_run_inputs=NULL WHERE id=?1",
            (accepted.attempts[0].id.clone(),),
        )
        .await
        .unwrap();
        let pending =
            crate::operator_requests::resolution::reconcile_pending(&orch, "project").await;
        assert!(
            pending.reclaim_deferred.is_some(),
            "a legacy acceptance may still need its commit pinned"
        );
    }

    #[tokio::test]
    async fn issue_resolution_replays_without_revoking_a_granted_attempt() {
        use store::{RunRequestResolution, RunRequestResolutionEdge};

        let orch = fixture().await;
        let issue_uri = "cairn://p/project/1";
        let mut issue_act = act();
        issue_act.node = format!("{issue_uri}/1/builder/task/child");
        let repo = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let output = std::process::Command::new("git")
                .current_dir(repo.path())
                .args(args)
                .output()
                .unwrap();
            assert!(output.status.success(), "{output:?}");
            String::from_utf8(output.stdout).unwrap().trim().to_string()
        };
        git(&["init", "-b", "main"]);
        git(&[
            "-c",
            "user.name=Cairn",
            "-c",
            "user.email=test@example.invalid",
            "-c",
            "commit.gpgsign=false",
            "commit",
            "--allow-empty",
            "-m",
            "input",
        ]);
        issue_act.commit = git(&["rev-parse", "HEAD"]);
        orch.db
            .local
            .execute(
                "UPDATE projects SET repo_path=?1 WHERE id='project'",
                (repo.path().to_string_lossy().into_owned(),),
            )
            .await
            .unwrap();

        let scratch_owner = crate::node_scratch::owner::ScratchOwner {
            job_id: "job".into(),
            uri: format!("{issue_uri}/1/builder"),
            project_id: "project".into(),
            thread_id: None,
            issue_id: Some("issue".into()),
        };
        let scratch = crate::node_scratch::owner::open_for_owner(&orch.db.local, &scratch_owner)
            .await
            .unwrap();
        let (retained, _) = filed_with(&orch, issue_act.clone()).await;
        let retained = accept_as(
            &orch,
            &retained,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        let attempt = &retained.attempts[0];
        let inputs = store::held_run_inputs(&orch.db.local, &attempt.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(inputs.scratch.as_ref().unwrap().id, scratch.id);
        assert_eq!(inputs.scratch.as_ref().unwrap().head, None);
        assert!(store::run_commit_is_held(
            &orch.db.local,
            &retained.id,
            &attempt.id,
            &inputs.commit
        )
        .await
        .unwrap());
        dispatch_accepted(&orch, &attempt.authorization_event_id)
            .await
            .unwrap();
        let claimed = store::get_attempt(&orch.db.local, &attempt.id)
            .await
            .unwrap()
            .unwrap();

        let mut open_act = issue_act;
        open_act.command = "echo unaccepted".into();
        let mut contribution = retained.requesters[0].clone();
        contribution.rationale = "open card at resolution".into();
        let target = fenced_command::encode_act(&open_act).unwrap();
        let open = store::file_request_from_issue(
            &orch.db.local,
            &store::NormalizedRequest {
                workspace_id: retained.workspace_id.clone(),
                kind: RequestKind::FencedCommand,
                target: Some(target.clone()),
                target_identity: open_act.executor_id.clone(),
                coalescing_key: Some(fenced_command::coalescing_key(&target)),
                contribution,
            },
            Some(0),
            now(),
        )
        .await
        .unwrap()
        .request;
        let done = [RunRequestResolutionEdge {
            generation: 0,
            resolution: RunRequestResolution::Done,
            at: now(),
        }];
        for _ in 0..2 {
            let revoked =
                store::reconcile_run_request_resolution(&orch.db.local, issue_uri, &done, now())
                    .await
                    .unwrap();
            assert!(revoked.is_empty());
        }
        let open = store::get_request(&orch.db.local, &open.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(open.state, RequestState::Failed);
        assert!(open.attempts.is_empty());
        assert!(wait::render_outcome(&open).contains("did not run"));
        let outbox = store::pending_outbox(&orch.db.local, 100).await.unwrap();
        assert_eq!(
            outbox
                .iter()
                .filter(|item| item.payload["phase"] == "run_retained")
                .count(),
            1,
        );
        crate::node_scratch::lifecycle::close_for_issue(&orch, "issue").await;
        assert!(
            crate::node_scratch::owner::open_by_uri(&orch.db.local, &scratch_owner.uri)
                .await
                .unwrap()
                .is_none()
        );
        let replacement =
            crate::node_scratch::owner::open_for_owner(&orch.db.local, &scratch_owner)
                .await
                .unwrap();
        assert_ne!(replacement.id, scratch.id);
        assert!(
            crate::node_scratch::owner::load(&orch.db.local, &scratch.id)
                .await
                .unwrap()
                .unwrap()
                .closed_at
                .is_none()
        );
        let claim = claimed.claim_id.as_deref().unwrap();
        store::mark_attempt_granted(&orch.db.local, &attempt.id, claim, 20)
            .await
            .unwrap();
        {
            let db = &orch.db.local;
            let _guard = crate::issues::crud::lock_resolution(db, "issue").await;
            crate::issues::crud::resolve_recording(
                db,
                orch.services.clock.as_ref(),
                "issue",
                crate::transitions::Resolution::Closed,
                None,
                &orch.anon_device_manager.device_id(),
            )
            .await
            .unwrap();
            super::resolution::reconcile(&orch, db, "issue", issue_uri)
                .await
                .unwrap();
        }
        assert_eq!(
            store::get_attempt(&orch.db.local, &attempt.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            RequestState::Acting,
        );
        super::resolution::clear_unsent_mark(&orch, &attempt.id, claim, 20)
            .await
            .unwrap();
        assert!(
            store::mark_attempt_granted(&orch.db.local, &attempt.id, claim, 21)
                .await
                .is_err()
        );
        let settled = store::get_request(&orch.db.local, &retained.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(settled.state, RequestState::Failed);
        assert_eq!(
            settled.attempts[0].authorization_event_id,
            attempt.authorization_event_id
        );
        assert!(wait::render_outcome(&settled).contains("closed before the command was sent"));
        assert!(!store::run_commit_is_held(
            &orch.db.local,
            &retained.id,
            &attempt.id,
            &inputs.commit
        )
        .await
        .unwrap());
        crate::issues::crud::unresolve(&orch.db.local, orch.services.clock.as_ref(), "issue")
            .await
            .unwrap();
        crate::node_scratch::lifecycle::close_ended(&orch).await;
        assert!(
            crate::node_scratch::owner::load(&orch.db.local, &scratch.id)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            crate::node_scratch::owner::open_by_uri(&orch.db.local, &scratch_owner.uri)
                .await
                .unwrap()
                .unwrap()
                .id,
            replacement.id
        );
    }

    #[tokio::test]
    async fn a_non_waiting_filing_answers_with_address_state_and_wake() {
        let orch = fixture().await;
        let (mut request, _) = filed_with(&orch, act()).await;
        request.facts.as_mut().unwrap().document = json!({"executor": {"name": "studio"}});
        let filer = origin(&orch, &callback("run")).await.unwrap();
        let filed = FiledOperatorRequest {
            contribution_id: String::new(),
            request,
            created: true,
            origin_uri: filer.uri,
            wake_destination: filer.home.clone(),
            adjustments: Vec::new(),
        };
        let (text, data) = wait::filed_reply(&filed, &[]);
        let uri = &filed.request.uri;
        assert_eq!(
            text,
            format!(
                "Filed {uri} (fenced_command, open): waiting for the operator to accept it on studio. Its outcome wakes {} when it settles; read {uri} for its state, or withdraw it with patch {{withdraw:true}}.\nTimeout: 1 min.",
                filer.home
            )
        );
        let serialized = json!({"summary": text, "data": data}).to_string();
        assert!(
            serialized.len() < 600,
            "{} bytes: {serialized}",
            serialized.len()
        );
    }

    #[tokio::test]
    async fn a_covered_request_carries_its_read_and_both_replies_name_it() {
        let orch = fixture().await;
        let mut short = act();
        short.timeout_ms = 900;
        let (mut request, _) = filed_with(&orch, short).await;
        request.facts.as_mut().unwrap().document = json!({
            "executor": {"name": "studio"},
            "readAlternative": "cairn://logs?process=orch&date=2026-12-11",
        });
        assert_eq!(request.state, RequestState::Open);
        let filer = origin(&orch, &callback("run")).await.unwrap();
        let filed = FiledOperatorRequest {
            contribution_id: String::new(),
            request,
            created: true,
            origin_uri: filer.uri,
            wake_destination: filer.home,
            adjustments: Vec::new(),
        };
        let line = fenced_command::read_alternative::covered_line(
            "cairn://logs?process=orch&date=2026-12-11",
            "studio",
        );
        let (text, _) = wait::filed_reply(&filed, &[]);
        assert!(text.ends_with(&line), "{text}");
        let summary = wait::filed_summary(&filed, &[]);
        assert!(summary.ends_with(&line), "{summary}");
        for reply in [text, summary] {
            assert!(reply.contains("Timeout: 0.9 s"), "{reply}");
            assert!(reply.contains("before it starts"), "{reply}");
        }
        let mut declined = filed.request;
        declined.state = RequestState::Declined;
        let outcome = wait::render_outcome(&declined);
        assert!(outcome.contains("Timeout: 0.9 s"), "{outcome}");
        assert!(outcome.contains("nothing ran"), "{outcome}");
    }

    async fn authorization_events(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt("SELECT COUNT(*) FROM authorization_events", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
            .unwrap()
    }

    pub(super) async fn accept_as(
        orch: &Orchestrator,
        card: &OperatorRequest,
        (principal, appearance): (PrincipalRef, AppearanceSnapshot),
    ) -> Result<OperatorRequest, String> {
        accepted(
            accept(
                orch,
                &card.id,
                card.revision,
                card.facts.as_ref().unwrap().version,
                &principal,
                &appearance,
            )
            .await,
        )
    }

    pub(super) fn card_document(floor: &str) -> serde_json::Value {
        let act = act();
        json!({
            "executor": {"name": "studio", "os": "macos", "executorId": act.executor_id, "deviceId": act.device_id, "credentialFloor": floor},
            "commit": {"id": act.commit, "branch": act.branch, "diffUri": "x/diff"},
            "cwd": "", "command": act.command, "interpreter": "bash", "timeoutMs": act.timeout_ms, "node": act.node,
        })
    }

    async fn stored_facts(orch: &Orchestrator, id: &str) -> RequestFacts {
        store::get_request(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap()
            .facts
            .unwrap()
    }

    async fn recompute_for(orch: &Orchestrator, executor_id: &str) -> Vec<String> {
        let concerned =
            republish::concerned(orch, &republish::FactsInput::Executor(executor_id.into())).await;
        for id in &concerned {
            republish::recompute(orch, id).await;
        }
        concerned
    }

    #[tokio::test]
    async fn a_detach_and_reattach_republish_with_no_read_or_press() {
        let (orch, emitter) = capturing_fixture().await;
        let (card, consumer) = filed_with(&orch, act()).await;
        let shown = card.facts.as_ref().unwrap().version;
        delivery::drain_once(&orch).await.unwrap();
        let heard = |emitter: &cairn_core_base::services::testing::CapturingEmitter| {
            emitter
                .events_named("db-change")
                .iter()
                .filter(|change| change["table"] == "requests" && change["requestId"] == card.id)
                .count()
        };
        let before = heard(&emitter);

        *consumer.facts_error.lock().unwrap() = Some("studio is offline".into());
        assert_eq!(recompute_for(&orch, "exec-1").await, vec![card.id.clone()]);
        let offline = stored_facts(&orch, &card.id).await;
        assert_eq!(offline.version, shown + 1);
        assert_eq!(offline.unavailable.as_deref(), Some("studio is offline"));
        delivery::drain_once(&orch).await.unwrap();
        assert!(heard(&emitter) > before, "the card hears of the change");

        *consumer.facts_error.lock().unwrap() = None;
        recompute_for(&orch, "exec-1").await;
        let back = stored_facts(&orch, &card.id).await;
        assert_eq!(back.version, shown + 2);
        assert_eq!(back.unavailable, None);

        consumer
            .facts
            .lock()
            .unwrap()
            .fenced_command
            .as_mut()
            .unwrap()
            .witness
            .connection_generation += 1;
        recompute_for(&orch, "exec-1").await;
        assert_eq!(stored_facts(&orch, &card.id).await.version, shown + 2);
        assert!(recompute_for(&orch, "exec-2").await.is_empty());
    }

    #[tokio::test]
    async fn a_scratch_burst_writes_no_facts_version() {
        let orch = fixture().await;
        let (card, consumer) = filed_with(&orch, act()).await;
        let shown = card.facts.as_ref().unwrap().version;
        for write in 0..100 {
            consumer
                .facts
                .lock()
                .unwrap()
                .fenced_command
                .as_mut()
                .unwrap()
                .scratch_head = Some(format!("head-{write}"));
            refresh_facts(&orch, &card.id).await.unwrap();
        }
        assert_eq!(stored_facts(&orch, &card.id).await.version, shown);
    }

    #[tokio::test]
    async fn a_reconnect_and_scratch_write_since_the_card_accept_bound_to_current_facts() {
        let orch = fixture().await;
        let (card, consumer) = filed_with(&orch, act()).await;
        let shown = card.facts.as_ref().unwrap().version;
        {
            let mut facts = consumer.facts.lock().unwrap();
            let current = facts.fenced_command.as_mut().unwrap();
            current.witness.connection_generation = 5;
            current.witness.floor_measured_at_unix_ms = 2;
            current.scratch_head = Some("h2".into());
        }
        let now_ms = chrono::Utc::now().timestamp_millis();
        let accepted = accept_as(&orch, &card, device_owner(now_ms)).await.unwrap();
        let bound = &accepted.attempts[0].acceptance;
        let fenced = bound.fenced_command.as_ref().unwrap();
        assert_eq!(fenced.witness.connection_generation, 5);
        assert_eq!(fenced.scratch_head.as_deref(), Some("h2"));
        assert_eq!(bound.facts_version, shown);
        assert_eq!(bound.shown_facts_version, Some(shown));
        let rebound: Vec<_> = bound.rebound.iter().map(|change| change.field).collect();
        for field in [
            materiality::FactField::ConnectionGeneration,
            materiality::FactField::FloorMeasuredAt,
            materiality::FactField::ScratchHead,
        ] {
            assert!(rebound.contains(&field), "{rebound:?}");
        }
        let journal: String = orch
            .db
            .local
            .query_opt(
                "SELECT request_acceptance_json FROM authorization_events WHERE outcome='request_accepted'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .unwrap();
        let journaled: RequestAcceptance = serde_json::from_str(&journal).unwrap();
        assert_eq!(journaled.shown_facts_version, Some(shown));
        assert_eq!(journaled.rebound, bound.rebound);
        assert_eq!(journaled.operator, bound.operator);
    }

    #[tokio::test]
    async fn a_changed_floor_verdict_answers_changed_and_the_next_press_accepts() {
        let orch = fixture().await;
        let (card, consumer) = filed_with(&orch, act()).await;
        consumer.facts.lock().unwrap().document = card_document("holds");
        refresh_facts(&orch, &card.id).await.unwrap();
        let card = get(&orch, &card.id).await.unwrap().unwrap();
        consumer.facts.lock().unwrap().document = card_document("cannot be applied");
        let now_ms = chrono::Utc::now().timestamp_millis();
        let AcceptOutcome::Changed {
            request,
            changes,
            summary,
        } = accept_shown(&orch, &card, device_owner(now_ms)).await
        else {
            panic!("a changed floor verdict must be re-read");
        };
        assert!(changes
            .iter()
            .any(|change| change.field == materiality::FactField::CredentialFloor));
        assert!(
            summary.contains("holds") && summary.contains("cannot be applied"),
            "{summary}"
        );
        assert!(!summary.contains("refresh"), "{summary}");
        assert!(request.facts.as_ref().unwrap().version > card.facts.as_ref().unwrap().version);
        assert!(request.attempts.is_empty());
        let accepted = accept_as(&orch, &request, device_owner(now_ms))
            .await
            .unwrap();
        assert_eq!(accepted.state, RequestState::Accepted);
    }

    #[tokio::test]
    async fn only_a_fresh_device_owner_check_accepts_and_every_refusal_writes_nothing() {
        let orch = fixture().await;
        let card = filed(&orch).await;
        let before = authorization_events(&orch).await;
        let now_ms = chrono::Utc::now().timestamp_millis();

        let plain = accept_as(&orch, &card, operator()).await.unwrap_err();
        assert!(
            plain.contains("requires local user verification"),
            "{plain}"
        );
        for stale_at in [now_ms - 120_000, now_ms + 60_000] {
            let stale = accept_as(&orch, &card, device_owner(stale_at))
                .await
                .unwrap_err();
            assert!(stale.contains("not fresh"), "{stale}");
        }
        assert_eq!(authorization_events(&orch).await, before);
        let unchanged = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(unchanged.state, RequestState::Open);
        assert!(unchanged.attempts.is_empty());

        let accepted = accept_as(&orch, &card, device_owner(now_ms)).await.unwrap();
        assert_eq!(accepted.attempts.len(), 1);
        assert!(authorization_events(&orch).await > before);
        let frozen = &accepted.attempts[0].acceptance;
        assert!(meets_policy(RequestKind::FencedCommand, &frozen.appearance, None).is_ok());
        assert!(meets_policy(RequestKind::FencedCommand, &operator().1, None).is_err());
    }
}

mod raw_act_recovery {
    use super::fenced_command_acceptance::{accept_as, act, device_owner, filed_with};
    use super::*;
    use cairn_common::executor_protocol::{
        CellOutcome, ExecutorMessage, ExecutorSubstrateReport, FleetSnapshot, GrantedAttempt,
    };
    use fenced_command::consumer::FencedCommandConsumer;

    async fn started() -> (Orchestrator, OperatorRequest, String) {
        started_on("exec-1").await
    }

    async fn started_on(executor: &str) -> (Orchestrator, OperatorRequest, String) {
        let orch = fixture().await;
        let mut act = act();
        act.executor_id = executor.into();
        act.device_id = format!("device-{executor}");
        act.timeout_ms = 6 * 60 * 60 * 1_000;
        let (card, _) = filed_with(&orch, act).await;
        let accepted = accept_as(
            &orch,
            &card,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        let attempt = accepted.attempts[0].id.clone();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let claim = get(&orch, &card.id).await.unwrap().unwrap().attempts[0]
            .claim_id
            .clone()
            .unwrap();
        store::mark_attempt_granted(&orch.db.local, &attempt, &claim, 1)
            .await
            .unwrap();
        let _executor = orch.fleet.attach_reported_machine_for_test(
            executor,
            &[(&format!("fenced_command:{attempt}"), &attempt)],
        );
        (orch, card, attempt)
    }

    async fn restart(orch: Orchestrator) -> (Orchestrator, Arc<FencedCommandConsumer>) {
        let db = orch.db.clone();
        let config = orch.config_dir.clone();
        drop(orch);
        let restarted = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config,
            crate::surface_testing::surface_ports(),
        )
        .build();
        let consumer = FencedCommandConsumer::new();
        restarted
            .operator_requests
            .register(consumer.clone())
            .unwrap();
        restarted.fleet.await_restart_adoptions_loaded().await;
        (restarted, consumer)
    }

    fn account(orch: &Orchestrator, attempt: Option<&str>) {
        account_on(orch, "exec-1", attempt);
    }

    fn account_on(orch: &Orchestrator, executor: &str, attempt: Option<&str>) {
        let mut snapshot = FleetSnapshot::default();
        if let Some(attempt) = attempt {
            snapshot.granted_attempts.push(GrantedAttempt {
                request_id: format!("fenced_command:{attempt}"),
                attempt_id: attempt.into(),
            });
        }
        post_snapshot(orch, executor, snapshot);
    }

    fn account_with(
        orch: &Orchestrator,
        executor: &str,
        attempt: &str,
        key: &str,
        entry: serde_json::Value,
    ) {
        let mut snapshot = serde_json::to_value(FleetSnapshot::default()).unwrap();
        snapshot[key] = serde_json::json!([entry]);
        let mut snapshot: FleetSnapshot = serde_json::from_value(snapshot).unwrap();
        snapshot.granted_attempts.push(GrantedAttempt {
            request_id: format!("fenced_command:{attempt}"),
            attempt_id: attempt.into(),
        });
        post_snapshot(orch, executor, snapshot);
    }

    const REPORTED_START_MS: i64 = 1_000;

    fn account_running_on(orch: &Orchestrator, executor: &str, attempt: &str) {
        account_with(
            orch,
            executor,
            attempt,
            "executingRequests",
            serde_json::json!({
                "requestId": format!("fenced_command:{attempt}"), "attemptId": attempt,
                "startedAtUnixMs": REPORTED_START_MS, "processIds": [1],
            }),
        );
    }

    fn post_snapshot(orch: &Orchestrator, executor: &str, snapshot: FleetSnapshot) {
        orch.fleet.handle_executor_message(
            executor,
            orch.fleet.link_generation(executor).unwrap(),
            ExecutorMessage::SnapshotUpdated {
                snapshot,
                health: ExecutorSubstrateReport::default(),
            },
        );
    }

    fn complete(orch: &Orchestrator, attempt: &str) {
        complete_cell(orch, attempt, attempt);
    }

    fn complete_cell(orch: &Orchestrator, attempt: &str, cell_attempt: &str) {
        complete_cell_on(orch, "exec-1", attempt, cell_attempt);
    }

    fn complete_cell_on(orch: &Orchestrator, executor: &str, attempt: &str, cell_attempt: &str) {
        let request_id = format!("fenced_command:{attempt}");
        orch.fleet.handle_executor_message(
            executor,
            orch.fleet.link_generation(executor).unwrap(),
            ExecutorMessage::Result {
                request_id: request_id.clone(),
                attempt_id: cell_attempt.into(),
                outcome: CellOutcome::Completed {
                    request_id,
                    attempt_id: cell_attempt.into(),
                    exit_code: Some(23),
                    output: "stress iteration 10 completed\n".into(),
                    timed_out: false,
                    metadata: orch.fleet.execution_meta_for_test(),
                    mutation_delta: None,
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: None,
                },
            },
        );
    }

    async fn follow_existing_cell(
        orch: Orchestrator,
        consumer: Arc<FencedCommandConsumer>,
        request_id: &str,
        attempt: &str,
        finished_while_down: bool,
        first_evicted: bool,
    ) {
        consumer.recover(&orch).await.unwrap();
        assert_eq!(
            get(&orch, request_id).await.unwrap().unwrap().state,
            RequestState::Acting
        );
        let mut executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        let cell_attempt = if first_evicted {
            format!("{attempt}-unsandboxed")
        } else {
            attempt.into()
        };
        if finished_while_down {
            complete_cell(&orch, attempt, &cell_attempt);
            consumer.recover(&orch).await.unwrap();
            assert!(get(&orch, request_id).await.unwrap().unwrap().attempts[0]
                .outcome
                .is_none());
            account(&orch, None);
        } else {
            account(&orch, Some(attempt));
            consumer.recover(&orch).await.unwrap();
            let execution = orch.fleet.operator_act_state(attempt).unwrap();
            assert_eq!(execution["state"], "claimed");
            assert_eq!(execution["executor_id"], "exec-1");
            assert_eq!(execution["cell_attempt_id"], attempt);
            if !first_evicted {
                let request_id = format!("fenced_command:{attempt}");
                account_with(
                    &orch,
                    "exec-1",
                    attempt,
                    "preparingRequests",
                    serde_json::json!({
                        "requestId": request_id, "attemptId": attempt, "phase": "waiting",
                        "detail": "for other compiles here to end: the command sets its own build jobs, so it runs alone",
                        "preparingSinceUnixMs": 1, "phaseSinceUnixMs": 1,
                    }),
                );
                let execution = orch.fleet.operator_act_state(attempt).unwrap();
                assert_eq!(execution["state"], "preparing", "{execution}");
                assert!(execution["sentence"]
                    .as_str()
                    .unwrap()
                    .starts_with("not started;"));
                account_running_on(&orch, "exec-1", attempt);
                let execution = orch.fleet.operator_act_state(attempt).unwrap();
                assert_eq!(execution["state"], "running", "{execution}");
                assert_eq!(execution["since_ms"], REPORTED_START_MS);
            }
            complete(&orch, attempt);
        }
        while let Ok(frame) = executor.try_recv() {
            assert!(!matches!(
                frame,
                ExecutorMessage::ResultAck { .. }
                    | ExecutorMessage::Cancel { .. }
                    | ExecutorMessage::Granted { .. }
            ));
        }
        consumer.recover(&orch).await.unwrap();
        let done = get(&orch, request_id).await.unwrap().unwrap();
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(done.attempts[0].outcome, Some(RequestAttemptOutcome::Done));
        let evidence = &done.attempts[0].report.as_ref().unwrap()["evidence"];
        assert_eq!(evidence["ran"], true);
        assert_eq!(evidence["exitCode"], 23);
        assert_eq!(evidence["output"], "stress iteration 10 completed\n");
        assert_eq!(evidence["cellAttemptId"], cell_attempt);
        if first_evicted {
            assert!(evidence["detail"]
                .as_str()
                .unwrap()
                .contains("no longer retains the first"));
        }
        assert!(std::iter::from_fn(|| executor.try_recv().ok()).any(|frame|
            matches!(frame, ExecutorMessage::ResultAck { attempt_id, .. } if attempt_id == cell_attempt)
        ));
        consumer.recover(&orch).await.unwrap();
        assert!(orch.fleet.operator_act_state(attempt).is_none());
    }

    #[tokio::test]
    async fn a_relaunch_holds_a_sent_act_until_its_real_result_settles_it() {
        let (orch, card, attempt) = started().await;
        let held = orch
            .fleet
            .relaunch_held_acts_on(&orch.db.local, "exec-1")
            .await
            .unwrap();
        assert_eq!(held.len(), 1);
        assert_eq!(held[0].attempt, attempt);
        assert_eq!(held[0].request, card.uri);
        assert_eq!(held[0].started_at_unix_ms, 1);
        assert_eq!(held[0].deadline_unix_ms, 1 + 6 * 60 * 60 * 1_000);
        assert!(orch
            .fleet
            .relaunch_held_acts(&orch.db.local)
            .await
            .unwrap()
            .is_empty());

        let (orch, consumer) = restart(orch).await;
        follow_existing_cell(orch.clone(), consumer, &card.id, &attempt, false, false).await;
        assert!(orch
            .fleet
            .relaunch_held_acts_on(&orch.db.local, "exec-1")
            .await
            .unwrap()
            .is_empty());
    }

    #[cfg(target_os = "macos")]
    #[tokio::test]
    async fn a_relaunch_waits_on_a_running_act_and_parks_the_next_until_released() {
        use crate::rebuilds::consumer::tests::{fixture_on, launched};
        use cairn_config::fleet::COLOCATED_EXECUTOR_ID as HERE;
        use std::time::Duration;

        let (orch, card, attempt) = started_on(HERE).await;
        let (orch, consumer) = restart(orch).await;
        consumer.recover(&orch).await.unwrap();
        let _executor = orch.fleet.attach_unreported_machine_for_test(HERE);
        account_running_on(&orch, HERE, &attempt);
        consumer.recover(&orch).await.unwrap();
        let execution = orch.fleet.operator_act_state(&attempt).unwrap();
        assert_eq!(execution["state"], "running", "{execution}");
        assert_eq!(execution["since_ms"], REPORTED_START_MS);

        let rebuild = fixture_on(orch.clone());
        let (_, id) = launched(&rebuild).await;
        let acting = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(acting.state, RequestState::Acting, "{acting:#?}");
        rebuild.append(
            &id,
            json!({"type":"phase","name":"relaunch-wait","state":"started"}),
        );
        rebuild.consumer.reconcile(&orch).await.unwrap();
        let answer = rebuild.host().rebuilds.join(&id).join("relaunch.json");
        let read = || -> serde_json::Value {
            serde_json::from_str(&std::fs::read_to_string(&answer).unwrap()).unwrap()
        };
        let written = read();
        assert_eq!(written["clear"], json!(false));
        assert_eq!(written["holding"].as_array().unwrap().len(), 1);
        assert_eq!(written["holding"][0]["request"], json!(card.uri));
        assert_eq!(written["holding"][0]["attempt"], json!(attempt));

        let mut next = act();
        next.executor_id = HERE.into();
        let next = fenced_command::OperatorAct::for_test_cell(next, "fenced_command:next", "next")
            .recording_its_grant();
        let submitting = next.submitted_on_a_task(orch.clone());
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            !submitting.is_finished(),
            "the next act went on during the wait"
        );
        assert!(orch.fleet.operator_act_state("next").is_none());
        rebuild.consumer.reconcile(&orch).await.unwrap();
        assert_eq!(read()["holding"].as_array().unwrap().len(), 1);

        complete_cell_on(&orch, HERE, &attempt, &attempt);
        consumer.recover(&orch).await.unwrap();
        let done = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(done.state, RequestState::Done, "{done:#?}");
        let evidence = &done.attempts[0].report.as_ref().unwrap()["evidence"];
        assert_eq!(evidence["exitCode"], 23);
        assert_eq!(evidence["output"], "stress iteration 10 completed\n");
        rebuild.consumer.reconcile(&orch).await.unwrap();
        let written = read();
        assert_eq!(written["clear"], json!(true));
        assert_eq!(written["holding"], json!([]));
        assert!(!submitting.is_finished(), "a clear answer is not a release");
        assert!(orch.fleet.operator_act_state("next").is_none());

        rebuild.append(
            &id,
            json!({"type":"outcome","outcome":"failed","summary":"the build was cancelled"}),
        );
        rebuild.consumer.reconcile(&orch).await.unwrap();
        tokio::time::timeout(Duration::from_secs(10), async {
            while orch.fleet.operator_act_state("next").is_none() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("released, the next act goes on to placement");
        submitting.abort();
    }

    const RESTART_PHASE: &str = "CAIRN_TEST_OPERATOR_RESTART_PHASE";
    const RESTART_CLAIM: &str = "CAIRN_TEST_OPERATOR_RESTART_CLAIM";

    async fn restart_process(phase: &str, claim: Option<&str>) -> std::process::Output {
        let module = module_path!().split_once("::").unwrap().1;
        let test = format!(
            "{module}::a_replacement_runner_follows_the_running_cell_and_adopts_an_offline_completion"
        );
        let mut command = tokio::process::Command::new(std::env::current_exe().unwrap());
        command
            .kill_on_drop(true)
            .args(["--exact", &test, "--nocapture"])
            .env(RESTART_PHASE, phase);
        if let Some(claim) = claim {
            command.env(RESTART_CLAIM, claim);
        }
        let output = tokio::time::timeout(std::time::Duration::from_secs(60), command.output())
            .await
            .expect("restart subprocess hung")
            .unwrap();
        assert!(
            output.status.success(),
            "{phase} process failed: {}\n{}",
            String::from_utf8_lossy(&output.stdout),
            String::from_utf8_lossy(&output.stderr)
        );
        output
    }

    #[tokio::test]
    async fn a_replacement_runner_follows_the_running_cell_and_adopts_an_offline_completion() {
        match std::env::var(RESTART_PHASE).ok().as_deref() {
            Some("claim") => {
                let (orch, card, attempt) = started().await;
                println!(
                    "OPERATOR_RESTART_CLAIM {}",
                    json!({
                        "root": orch.config_dir, "request": card.id, "attempt": attempt,
                        "pid": std::process::id(),
                    })
                );
                return;
            }
            Some("recover") => {
                let claim: serde_json::Value =
                    serde_json::from_str(&std::env::var(RESTART_CLAIM).unwrap()).unwrap();
                assert_ne!(claim["pid"], json!(std::process::id()));
                let root = std::path::PathBuf::from(claim["root"].as_str().unwrap());
                let local = LocalDb::open_migrated_for_test(root.join("requests.db"))
                    .await
                    .unwrap();
                let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
                let orch = OrchestratorBuilder::new(
                    Arc::new(DbState::new(Arc::new(local), search)),
                    Arc::new(TestServicesBuilder::new().build()),
                    root,
                    crate::surface_testing::surface_ports(),
                )
                .build();
                let consumer = FencedCommandConsumer::new();
                orch.operator_requests.register(consumer.clone()).unwrap();
                orch.fleet.await_restart_adoptions_loaded().await;
                follow_existing_cell(
                    orch,
                    consumer,
                    claim["request"].as_str().unwrap(),
                    claim["attempt"].as_str().unwrap(),
                    false,
                    false,
                )
                .await;
                return;
            }
            Some(other) => panic!("unexpected operator restart phase: {other}"),
            None => {}
        }
        let written = restart_process("claim", None).await;
        let stdout = String::from_utf8(written.stdout).unwrap();
        let claim = stdout
            .lines()
            .find_map(|line| {
                line.split_once("OPERATOR_RESTART_CLAIM ")
                    .map(|(_, claim)| claim)
            })
            .expect("claim process printed its persisted identity");
        restart_process("recover", Some(claim)).await;

        for first_evicted in [false, true] {
            let (orch, card, attempt) = started().await;
            let (orch, consumer) = restart(orch).await;
            follow_existing_cell(orch, consumer, &card.id, &attempt, true, first_evicted).await;
        }
    }

    #[tokio::test]
    async fn an_executor_account_omitting_the_cell_settles_with_that_evidence() {
        let (orch, card, _) = started().await;
        let (orch, consumer) = restart(orch).await;
        let _executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        account(&orch, None);
        consumer.recover(&orch).await.unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(
            request.attempts[0].outcome,
            Some(RequestAttemptOutcome::Inconclusive)
        );
        let detail = request.attempts[0].report.as_ref().unwrap()["evidence"]["detail"]
            .as_str()
            .unwrap();
        assert!(
            detail.contains("exec-1")
                && detail.contains("ordered account")
                && detail.contains("omits"),
            "{detail}"
        );
    }

    #[tokio::test]
    async fn an_act_known_only_to_have_started_says_so_and_is_never_sent_again() {
        let (orch, card, attempt) = started().await;
        let (orch, consumer) = restart(orch).await;
        let mut executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        let request_id = format!("fenced_command:{attempt}");
        orch.fleet.handle_executor_message(
            "exec-1",
            orch.fleet.link_generation("exec-1").unwrap(),
            ExecutorMessage::Result {
                request_id: request_id.clone(),
                attempt_id: attempt.clone(),
                outcome: CellOutcome::FailedAfterExecution {
                    request_id,
                    attempt_id: attempt.clone(),
                    diagnostic: "the executor running it ended before it recorded a result".into(),
                    started_at_unix_ms: Some(1_797_966_164_340),
                },
            },
        );
        account(&orch, None);
        consumer.recover(&orch).await.unwrap();
        consumer.recover(&orch).await.unwrap();
        let settled = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(settled.attempts.len(), 1);
        assert_eq!(
            settled.attempts[0].outcome,
            Some(RequestAttemptOutcome::Inconclusive)
        );
        let told = wait::render_outcome(&settled);
        for said in [
            "the command started at 19:02:44Z, and how it ended is unknown",
            "never retried automatically",
            "ended before it recorded a result",
            "None of the command's output was recovered",
        ] {
            assert!(told.contains(said), "{told}");
        }
        assert!(!told.contains("whether the command ran"), "{told}");
        assert!(!told.contains("printed no output"), "{told}");
        let frames: Vec<_> = std::iter::from_fn(|| executor.try_recv().ok()).collect();
        assert_eq!(
            frames
                .iter()
                .filter(|frame| matches!(frame, ExecutorMessage::ResultAck { .. }))
                .count(),
            1
        );
        assert!(!frames
            .iter()
            .any(|frame| matches!(frame, ExecutorMessage::Granted { .. })));
    }

    #[tokio::test]
    async fn an_early_record_reports_its_real_exit_and_an_unconfirmed_scratch() {
        use cairn_common::executor_protocol::{
            ScratchSyncReport, ScratchWriteBackOutcome, ScratchWriteBackReport,
            SCRATCH_STAGE_UNCONFIRMED,
        };
        let (orch, card, attempt) = started().await;
        let (orch, consumer) = restart(orch).await;
        let _executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        let request_id = format!("fenced_command:{attempt}");
        orch.fleet.handle_executor_message(
            "exec-1",
            orch.fleet.link_generation("exec-1").unwrap(),
            ExecutorMessage::Result {
                request_id: request_id.clone(),
                attempt_id: attempt.clone(),
                outcome: CellOutcome::Completed {
                    request_id,
                    attempt_id: attempt.clone(),
                    exit_code: Some(7),
                    output: "finished just before the restart\n".into(),
                    timed_out: false,
                    metadata: orch.fleet.execution_meta_for_test(),
                    mutation_delta: None,
                    sandbox_denials: Vec::new(),
                    tracked_modifications: None,
                    node_scratch: Some(Box::new(ScratchSyncReport {
                        dirty: true,
                        unsynced_at_start: vec!["clone/".into()],
                        write_back: Some(ScratchWriteBackReport {
                            bytes: 0,
                            ms: 0,
                            outcome: ScratchWriteBackOutcome::Failed {
                                stage: SCRATCH_STAGE_UNCONFIRMED.into(),
                                detail: String::new(),
                            },
                        }),
                        ..Default::default()
                    })),
                },
            },
        );
        account(&orch, None);
        consumer.recover(&orch).await.unwrap();
        let settled = get(&orch, &card.id).await.unwrap().unwrap();
        let told = wait::render_outcome(&settled);
        for said in [
            "the act ran and the command exited 7",
            "finished just before the restart",
            "was not yet confirmed saved when Cairn stopped work on it",
            "entries Cairn never syncs when the command started",
            "`clone/`",
        ] {
            assert!(told.contains(said), "{told}");
        }
    }

    #[tokio::test]
    async fn a_build_volume_lost_under_the_command_is_inconclusive_not_nothing_ran() {
        let (orch, card, attempt) = started().await;
        let (orch, consumer) = restart(orch).await;
        let _executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        let request_id = format!("fenced_command:{attempt}");
        orch.fleet.handle_executor_message(
            "exec-1",
            orch.fleet.link_generation("exec-1").unwrap(),
            ExecutorMessage::Result {
                request_id,
                attempt_id: attempt.clone(),
                outcome: CellOutcome::Unavailable {
                    reason:
                        cairn_common::executor_protocol::CellUnavailableReason::BuildVolumeLost {
                            path: "/Volumes/Builds/cairn-executor".into(),
                        },
                    diagnostic: "the build volume went away while this work ran".into(),
                },
            },
        );
        account(&orch, None);
        consumer.recover(&orch).await.unwrap();
        let settled = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(
            settled.attempts[0].outcome,
            Some(RequestAttemptOutcome::Inconclusive)
        );
        assert_eq!(settled.attempts.len(), 1);
        let detail = settled.attempts[0].report.as_ref().unwrap()["evidence"]["detail"]
            .as_str()
            .unwrap();
        assert!(detail.contains("the command started"), "{detail}");
        assert!(!detail.contains("nothing ran"), "{detail}");
        let told = crate::operator_requests::wait::render_outcome(&settled);
        assert!(
            told.contains("whether the command ran is unknown"),
            "{told}"
        );
        assert!(told.contains("never retried automatically"), "{told}");
        assert!(!told.contains("did not run"), "{told}");
        assert!(orch.fleet.operator_act_state(&attempt).is_none());
    }

    #[tokio::test]
    async fn shutdown_result_waits_for_account_and_settles_with_teardown() {
        for result_first in [true, false] {
            let executor_id = crate::fleet::desktop_executor();
            let (orch, card, attempt) = started_on(executor_id).await;
            orch.fleet.begin_runner_shutdown();
            let (orch, consumer) = restart(orch).await;
            let mut executor = orch.fleet.attach_unreported_machine_for_test(executor_id);
            let request_id = format!("fenced_command:{attempt}");
            let send_result = || {
                orch.fleet.handle_executor_message(
                executor_id,
                orch.fleet.link_generation(executor_id).unwrap(),
                ExecutorMessage::Result {
                    request_id: request_id.clone(),
                    attempt_id: attempt.clone(),
                    outcome: CellOutcome::Completed {
                        request_id: request_id.clone(),
                        attempt_id: attempt.clone(),
                        exit_code: None,
                        output: json!([{
                            "header": "fenced_command", "body": "fixture was interrupted\n",
                            "succeeded": false, "suspended": false,
                            "startedAtUnixMs": 1, "finishedAtUnixMs": 98_001,
                            "durationMs": 98_000,
                            "stop": {"cause": "executorStopping", "reason": "runner restarting"},
                            "teardown": {
                                "atUnixMs": 1_797_050_032_000_i64, "graceMs": 2_000,
                                "signals": ["SIGTERM", "SIGKILL"], "exitedWithinGrace": false,
                                "treeConfirmedGone": true
                            }
                        }])
                        .to_string(),
                        timed_out: false,
                        metadata: cairn_common::executor_protocol::CellExecutionMeta {
                            duration_ms: Some(98_000),
                            ..orch.fleet.execution_meta_for_test()
                        },
                        mutation_delta: None,
                        sandbox_denials: Vec::new(),
                        tracked_modifications: None,
                        node_scratch: None,
                    },
                },
            );
            };
            if result_first {
                send_result();
                consumer.recover(&orch).await.unwrap();
                assert_eq!(
                    get(&orch, &card.id).await.unwrap().unwrap().state,
                    RequestState::Acting
                );
                account_on(&orch, executor_id, None);
            } else {
                account_running_on(&orch, executor_id, &attempt);
                send_result();
            }
            send_result();
            while let Ok(frame) = executor.try_recv() {
                assert!(!matches!(
                    frame,
                    ExecutorMessage::Granted { .. } | ExecutorMessage::ResultAck { .. }
                ));
            }
            orch.db
                .local
                .execute(
                    "CREATE TRIGGER refuse_raw_report BEFORE INSERT ON request_report_receipts
             BEGIN SELECT RAISE(ABORT, 'report unavailable'); END",
                    (),
                )
                .await
                .unwrap();
            assert!(consumer.recover(&orch).await.is_err());
            assert_eq!(
                get(&orch, &card.id).await.unwrap().unwrap().state,
                RequestState::Acting
            );
            assert_eq!(
                orch.fleet.operator_act_state(&attempt).unwrap()["state"],
                "completed"
            );
            assert!(!std::iter::from_fn(|| executor.try_recv().ok())
                .any(|frame| matches!(frame, ExecutorMessage::ResultAck { .. })));
            orch.db
                .local
                .execute("DROP TRIGGER refuse_raw_report", ())
                .await
                .unwrap();
            consumer.recover(&orch).await.unwrap();
            let request = get(&orch, &card.id).await.unwrap().unwrap();
            assert_eq!(request.attempts.len(), 1);
            assert_eq!(
                request.attempts[0].outcome,
                Some(RequestAttemptOutcome::Inconclusive)
            );
            let text = wait::render_outcome(&request);
            for evidence in [
                "the act ran and Cairn stopped the command at 04:33:52Z after 98.0 s",
                "runner restarting",
                "SIGTERM, then SIGKILL",
                "fixture was interrupted",
            ] {
                assert!(text.contains(evidence), "{text}");
            }
            assert!(request.attempts[0].report.as_ref().unwrap()["evidence"]["exitCode"].is_null());
            assert_eq!(std::iter::from_fn(|| executor.try_recv().ok()).filter(|frame|
            matches!(frame, ExecutorMessage::ResultAck { attempt_id, .. } if attempt_id == &attempt)
        ).count(), 1);
            consumer.recover(&orch).await.unwrap();
            assert!(orch.fleet.operator_act_state(&attempt).is_none());
            assert_eq!(
                store::pending_outbox(&orch.db.local, 200)
                    .await
                    .unwrap()
                    .into_iter()
                    .filter(|item| item.request_id == card.id
                        && item.kind == "wake"
                        && item.payload["requests"][0]["outcome"] == "inconclusive")
                    .count(),
                1
            );
        }
    }

    #[tokio::test]
    async fn invalid_executor_report_settles_immediately_through_the_validator() {
        let (orch, card, attempt_id) = started().await;
        let (orch, consumer) = restart(orch).await;
        let attempt = store::get_attempt(&orch.db.local, &attempt_id)
            .await
            .unwrap()
            .unwrap();
        let context = recover_claimed_request(
            &orch,
            &attempt.authorization_event_id,
            &attempt.acceptance,
            consumer,
        )
        .await
        .unwrap();
        fenced_command::consumer::settle_raw_report(
            &orch,
            &context,
            ConsumerReport {
                outcome: RequestAttemptOutcome::Done,
                document: json!({"invalid": true}),
                settled: true,
                built_commit: None,
            },
        )
        .await
        .unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(
            request.attempts[0].outcome,
            Some(RequestAttemptOutcome::Inconclusive)
        );
        let evidence = &request.attempts[0].report.as_ref().unwrap()["evidence"];
        assert_eq!(evidence["ran"], false);
        assert_eq!(evidence["cellAttemptId"], attempt_id);
        assert_eq!(
            evidence["detail"],
            "The executor report did not pass validation"
        );
    }

    #[tokio::test]
    async fn colocated_recovery_deadline_survives_restart_and_protects_a_live_cell() {
        let executor_id = crate::fleet::desktop_executor();
        for (live, fail_write) in [(false, false), (true, false), (false, true)] {
            let (orch, card, attempt) = started_on(executor_id).await;
            let (orch, consumer) = restart(orch).await;
            let start = super::now();
            consumer.recover_at(&orch, start).await.unwrap();
            let (orch, consumer) = restart(orch).await;
            let mut executor = orch.fleet.attach_unreported_machine_for_test(executor_id);
            consumer.recover_at(&orch, start + 150).await.unwrap();
            if live {
                account_running_on(&orch, executor_id, &attempt);
                let generation = orch.fleet.link_generation(executor_id).unwrap();
                let clock = orch.fleet.link_clock(executor_id, generation).unwrap();
                clock.stage_beats(180_000, 180_000, 0);
                assert!(orch.fleet.operator_act_live_until_ms(&attempt).is_none());
                clock.stage_beats(0, 0, 0);
                orch.fleet.handle_executor_message(
                    executor_id,
                    generation,
                    ExecutorMessage::HealthUpdated {
                        health: ExecutorSubstrateReport::default(),
                    },
                );
            }
            if live {
                assert!(orch
                    .fleet
                    .reserve_operator_timeout(&attempt, executor_id)
                    .is_none());
            }
            if fail_write {
                sql(
                    &orch,
                    "CREATE TRIGGER refuse_timeout_report BEFORE INSERT ON request_report_receipts
                     BEGIN SELECT RAISE(ABORT, 'timeout report unavailable'); END",
                )
                .await;
                assert!(consumer.recover_at(&orch, start + 300).await.is_err());
                assert_eq!(
                    get(&orch, &card.id).await.unwrap().unwrap().state,
                    RequestState::Acting
                );
                sql(&orch, "DROP TRIGGER refuse_timeout_report").await;
            }
            consumer.recover_at(&orch, start + 300).await.unwrap();
            while let Ok(frame) = executor.try_recv() {
                assert!(!matches!(
                    frame,
                    ExecutorMessage::Granted { .. } | ExecutorMessage::ResultAck { .. }
                ));
            }
            let request = get(&orch, &card.id).await.unwrap().unwrap();
            if live {
                assert_eq!(request.state, RequestState::Acting);
            } else {
                assert_eq!(
                    request.attempts[0].outcome,
                    Some(RequestAttemptOutcome::Inconclusive)
                );
                let text = wait::render_outcome(&request);
                assert!(
                    text.contains("whether the command ran is unknown"),
                    "{text}"
                );
                assert!(text.contains("within five minutes of recovery"), "{text}");
            }
        }
    }

    #[tokio::test(start_paused = true)]
    async fn an_executor_that_never_accounts_is_not_lost_to_a_shorter_timer() {
        let (orch, card, attempt) = started().await;
        let (orch, consumer) = restart(orch).await;
        consumer.recover(&orch).await.unwrap();
        tokio::time::advance(std::time::Duration::from_secs(3 * 60 * 60)).await;
        consumer.recover(&orch).await.unwrap();
        let _executor = orch.fleet.attach_unreported_machine_for_test("exec-1");
        tokio::time::advance(std::time::Duration::from_secs(3 * 60 * 60 - 1)).await;
        consumer.recover(&orch).await.unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(request.state, RequestState::Acting);
        assert!(request.attempts[0].outcome.is_none());
        assert!(request.attempts[0].report.is_none());
        assert_eq!(
            orch.fleet.operator_act_state(&attempt).unwrap()["state"],
            "awaiting_executor_account"
        );
    }
}

mod restart_carry {
    use super::fenced_command_acceptance::{accept_as, act, device_owner, filed_with};
    use super::*;
    use cairn_common::requests::{ExecutorFloorWitness, FencedCommandAcceptance};

    async fn interrupted() -> (Orchestrator, OperatorRequest, RequestAttempt) {
        let orch = fixture().await;
        let (card, _) = filed_with(&orch, act()).await;
        let accepted = accept_as(
            &orch,
            &card,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(request.state, RequestState::Acting);
        (orch, card, request.attempts[0].clone())
    }

    pub(super) async fn restart(
        orch: Orchestrator,
        kind: RequestKind,
    ) -> (Orchestrator, Arc<TestConsumer>) {
        let db = orch.db.clone();
        let config = orch.config_dir.clone();
        drop(orch);
        let written = chrono::Utc::now().timestamp();
        while chrono::Utc::now().timestamp() <= written {
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
        let restarted = OrchestratorBuilder::new(
            db,
            Arc::new(TestServicesBuilder::new().build()),
            config,
            crate::surface_testing::surface_ports(),
        )
        .boot_at(chrono::Utc::now().timestamp())
        .build();
        let consumer = register(&restarted, kind);
        (restarted, consumer)
    }

    pub(super) fn remeasured(consumer: &TestConsumer, scratch: Option<&str>) {
        *consumer.facts.lock().unwrap() = ActorFacts {
            upstream_contribution: None,
            upstream_contribution_open: None,
            document: json!({"source":"test-only physical evidence"}),
            running_version: None,
            main_commit: None,
            candidate_commit: None,
            base_commit: None,
            policy_project_id: None,
            drain: None,
            fenced_command: Some(FencedCommandAcceptance {
                act: act(),
                witness: ExecutorFloorWitness {
                    connection_generation: 1,
                    executor_build_id: "build-10".into(),
                    boot_generation: "boot-2".into(),
                    floor_fingerprint: "e".repeat(64),
                    floor_measured_at_unix_ms: 2,
                },
                scratch_head: scratch.map(str::to_string),
            }),
        };
    }

    pub(super) fn machine_back(
        orch: &Orchestrator,
    ) -> tokio::sync::mpsc::UnboundedReceiver<cairn_common::executor_protocol::ExecutorMessage>
    {
        let executor = orch.fleet.attach_reported_machine_for_test("exec-1", &[]);
        orch.fleet.advertise_containment_for_test("exec-1");
        executor
    }

    fn carried_child<'a>(request: &'a OperatorRequest, parent: &str) -> &'a RequestAttempt {
        request
            .attempts
            .iter()
            .find(|attempt| {
                attempt
                    .acceptance
                    .carried_from
                    .as_ref()
                    .is_some_and(|from| from.parent_attempt_id == parent)
            })
            .expect("the parent was carried")
    }

    fn attempt<'a>(request: &'a OperatorRequest, id: &str) -> &'a RequestAttempt {
        request.attempts.iter().find(|a| a.id == id).unwrap()
    }

    async fn carries(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt("SELECT COUNT(*) FROM request_attempt_carries", (), |row| {
                row.i64(0)
            })
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn an_unsent_acceptance_waits_for_its_machine_then_runs_with_no_second_acceptance() {
        let (orch, card, parent) = interrupted().await;
        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);

        carry::sweep(&orch).await.unwrap();
        let waiting = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(waiting.attempts.len(), 1);
        assert_eq!(waiting.state, RequestState::Acting);
        let reason = waiting.unavailable_reason.unwrap();
        assert!(reason.contains("accepted; waiting for"), "{reason}");

        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        let carried = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(carried.state, RequestState::Accepted);
        assert!(carried.unavailable_reason.is_none());
        let old = attempt(&carried, &parent.id);
        let new = carried_child(&carried, &parent.id);
        assert_eq!(old.state, RequestState::Failed);
        assert_eq!(old.outcome, Some(RequestAttemptOutcome::Cancelled));
        assert_eq!(old.report.as_ref().unwrap()["carriedTo"], json!(new.id));
        assert!(!store::outcome_reached(&carried, &[]));
        let from = new.acceptance.carried_from.as_ref().unwrap();
        assert_eq!(
            from.root_authorization_event_id,
            parent.authorization_event_id
        );
        assert_eq!(from.parent_binding_digest, parent.acceptance.binding.digest);
        assert_eq!(new.acceptance.appearance, parent.acceptance.appearance);
        assert_eq!(new.acceptance.accepted_at, parent.acceptance.accepted_at);
        let rebound: Vec<_> = new.acceptance.rebound.iter().map(|c| c.field).collect();
        assert!(
            rebound.contains(&materiality::FactField::BootGeneration),
            "{rebound:?}"
        );
        assert!(
            rebound.contains(&materiality::FactField::ExecutorBuild),
            "{rebound:?}"
        );
        let (reason, principal): (String, String) = orch
            .db
            .local
            .query_opt(
                "SELECT reason,principal_json FROM authorization_events WHERE id=?1",
                (new.authorization_event_id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(reason, "operator_request_carried_acceptance");
        assert!(principal.contains("runner_carry"), "{principal}");

        let principal_json: String = orch
            .db
            .local
            .query_opt(
                "SELECT principal_json FROM authorization_events WHERE id=?1",
                (parent.authorization_event_id.clone(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .unwrap();
        let tamper = |principal: &str| {
            format!(
                "DROP TRIGGER IF EXISTS authorization_events_no_update; UPDATE authorization_events SET principal_json='{}' WHERE id='{}';",
                principal.replace('\'', "''"),
                parent.authorization_event_id
            )
        };
        orch.db
            .local
            .execute_batch(&tamper(
                r#"{"node_uri":null,"run_id":null,"agent_id":"someone-else"}"#,
            ))
            .await
            .unwrap();
        let refused = dispatch_accepted(&orch, &new.authorization_event_id)
            .await
            .unwrap_err();
        assert!(refused.contains("root"), "{refused}");
        orch.db
            .local
            .execute_batch(&tamper(&principal_json))
            .await
            .unwrap();

        dispatch_accepted(&orch, &new.authorization_event_id)
            .await
            .unwrap();
        assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().state,
            RequestState::Acting
        );
        assert_eq!(carries(&orch).await, 1);
    }

    #[tokio::test]
    async fn a_floor_that_no_longer_holds_or_a_moved_scratch_reopens_and_nothing_runs() {
        for scratch_moved in [false, true] {
            let (orch, card, parent) = interrupted().await;
            let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
            if scratch_moved {
                remeasured(&consumer, Some("written-while-down"));
            } else {
                *consumer.facts_error.lock().unwrap() = Some(
                    "fenced_command is unavailable on studio (macos): its operator-credential floor is ambient".into(),
                );
            }
            let _executor = machine_back(&orch);
            carry::sweep(&orch).await.unwrap();
            let reopened = get(&orch, &card.id).await.unwrap().unwrap();
            assert_eq!(reopened.state, RequestState::Open);
            assert_eq!(reopened.attempts.len(), 1);
            let old = attempt(&reopened, &parent.id);
            assert_eq!(old.outcome, Some(RequestAttemptOutcome::Failed));
            let error = old.report.as_ref().unwrap()["error"]
                .as_str()
                .unwrap()
                .to_string();
            let expected = if scratch_moved { "$TMPDIR" } else { "floor" };
            assert!(
                error.contains(expected) && error.contains("nothing ran"),
                "{error}"
            );
            assert!(consumer.contexts.lock().unwrap().is_empty());
            assert_eq!(carries(&orch).await, 0);
        }
    }

    #[tokio::test]
    async fn a_claimed_declared_action_is_never_carried() {
        let orch = fixture().await;
        let mut release = act();
        release.command.clear();
        release.declaration = Some(cairn_common::requests::DeclaredAct {
            name: "release".into(),
            label: "Publish the release".into(),
            consequence: "Publishes 1.2.4.".into(),
            params: vec![],
            defined_by_commit: commit('a'),
            declaration_digest: "e".repeat(64),
            lands: None,
            then: None,
            action: Some(cairn_common::requests::DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "1.2.4".into(),
                rehearsal: false,
                channel: None,
                release_version: None,
            }),
        });
        let (card, _) = filed_with(&orch, release).await;
        let accepted = accept_as(
            &orch,
            &card,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(request.state, RequestState::Acting);
        assert_eq!(request.attempts.len(), 1);
        let refused = carry::evaluate(&orch, &request.attempts[0])
            .await
            .unwrap_err();
        assert!(refused.contains("recovered by its start key"), "{refused}");
    }

    #[tokio::test]
    async fn a_sent_act_is_never_carried_and_a_mark_taken_back_is() {
        let (orch, card, parent) = interrupted().await;
        let claim = parent.claim_id.clone().unwrap();
        store::mark_attempt_granted(&orch.db.local, &parent.id, &claim, 7)
            .await
            .unwrap();
        assert!(
            store::mark_attempt_granted(&orch.db.local, &parent.id, &claim, 8)
                .await
                .is_err()
        );
        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(request.state, RequestState::Acting);
        assert_eq!(request.attempts.len(), 1);
        assert!(request.unavailable_reason.is_none());
        let refused = carry::evaluate(&orch, &request.attempts[0])
            .await
            .unwrap_err();
        assert!(refused.contains("never carried"), "{refused}");

        store::clear_attempt_granted(&orch.db.local, &parent.id, &claim, 8)
            .await
            .unwrap();
        assert!(store::attempt_granted(&orch.db.local, &parent.id)
            .await
            .unwrap());
        store::clear_attempt_granted(&orch.db.local, &parent.id, &claim, 7)
            .await
            .unwrap();
        carry::sweep(&orch).await.unwrap();
        let carried = get(&orch, &card.id).await.unwrap().unwrap();
        carried_child(&carried, &parent.id);
    }

    #[tokio::test]
    async fn every_restart_carries_once_per_parent_from_the_same_root() {
        let (orch, card, parent) = interrupted().await;
        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        carry::sweep(&orch).await.unwrap();
        assert_eq!(carries(&orch).await, 0);

        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        let first =
            carried_child(&get(&orch, &card.id).await.unwrap().unwrap(), &parent.id).clone();
        carry::sweep(&orch).await.unwrap();
        assert_eq!(carries(&orch).await, 1);
        dispatch_accepted(&orch, &first.authorization_event_id)
            .await
            .unwrap();
        carry::sweep(&orch).await.unwrap();
        assert_eq!(carries(&orch).await, 1);
        let claimed = store::get_attempt(&orch.db.local, &first.id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.state, RequestState::Acting);
        assert!(carry::evaluate(&orch, &claimed).await.is_err());
        drop(_executor);

        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        let second = carried_child(&request, &first.id);
        let from = second.acceptance.carried_from.as_ref().unwrap();
        assert_eq!(
            from.root_authorization_event_id,
            parent.authorization_event_id
        );
        assert_eq!(
            from.parent_authorization_event_id,
            first.authorization_event_id
        );
        assert_eq!(carries(&orch).await, 2);

        let mut again = second.acceptance.clone();
        again.attempt_id = uuid::Uuid::new_v4().to_string();
        assert!(store::carry_attempt(&orch.db.local, None, &again, now())
            .await
            .is_err());
        dispatch_accepted(&orch, &second.authorization_event_id)
            .await
            .unwrap();
        assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn its_filer_may_withdraw_it_while_it_waits_and_nothing_runs() {
        let (orch, card, parent) = interrupted().await;
        let (orch, consumer) = restart(orch, RequestKind::FencedCommand).await;
        remeasured(&consumer, None);
        let input = WithdrawalInput::parse(&json!({"withdraw":true})).unwrap();
        let refusal = withdraw_with(&orch, &callback("thread-run"), &card.id, input)
            .await
            .err()
            .expect("a parent cannot settle an acceptance");
        assert!(refusal.contains("nothing was withdrawn"), "{refusal}");
        let unchanged = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(
            unchanged.current_attempt.as_deref(),
            Some(parent.id.as_str())
        );
        assert!(attempt(&unchanged, &parent.id).outcome.is_none());
        let withdrawn = withdraw(&orch, &callback("run"), &card.id).await.unwrap();
        assert_eq!(withdrawn.state, RequestState::Withdrawn);
        let old = attempt(&withdrawn, &parent.id);
        assert_eq!(old.outcome, Some(RequestAttemptOutcome::Failed));
        let error = old.report.as_ref().unwrap()["error"].as_str().unwrap();
        assert!(error.contains("withdrawn by its filer"), "{error}");
        let _executor = machine_back(&orch);
        carry::sweep(&orch).await.unwrap();
        assert!(consumer.contexts.lock().unwrap().is_empty());
        assert_eq!(carries(&orch).await, 0);
    }

    #[tokio::test]
    async fn a_stopping_runner_neither_dispatches_nor_ends_an_acceptance() {
        let orch = fixture().await;
        let (card, consumer) = filed_with(&orch, act()).await;
        let accepted = accept_as(
            &orch,
            &card,
            device_owner(chrono::Utc::now().timestamp_millis()),
        )
        .await
        .unwrap();
        orch.fleet.begin_runner_shutdown();
        assert!(
            dispatch_accepted(&orch, &accepted.attempts[0].authorization_event_id)
                .await
                .is_err()
        );
        let request = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(request.state, RequestState::Accepted);
        assert!(request.attempts[0].outcome.is_none());
        assert!(consumer.contexts.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_device_owner_acceptance_is_carried() {
        let orch = fixture().await;
        register(&orch, RequestKind::LiftDrain);
        let card = file_machine_lift(&orch).await;
        let request = accept_card(&orch, &card).await.unwrap();
        let parent = request.attempts[0].clone();
        let (orch, consumer) = restart(orch, RequestKind::LiftDrain).await;
        consumer
            .facts
            .lock()
            .unwrap()
            .drain
            .as_mut()
            .unwrap()
            .machine_revision = 10;
        carry::evaluate_gated(&orch, &parent).await.unwrap();
        let after = get(&orch, &card.id).await.unwrap().unwrap();
        let child = carried_child(&after, &parent.id);
        assert_eq!(
            child.acceptance.drain.as_ref().unwrap().machine_revision,
            10
        );
        dispatch_accepted(&orch, &child.authorization_event_id)
            .await
            .unwrap();
        assert_eq!(consumer.contexts.lock().unwrap().len(), 1);
    }
}

mod chain_processor {
    use super::fenced_command_acceptance::{accept_as, act, device_owner, filed_with};
    use super::*;
    use crate::publications::StartRequest;
    use cairn_common::requests::{
        DeclaredAct, DeclaredLands, DeclaredPublish, DeclaredThen, FencedCommandAct, ThenList,
    };

    fn bump() -> FencedCommandAct {
        bump_then(ThenList(vec![DeclaredThen::Rebuild]))
    }

    fn release(version: &str) -> DeclaredThen {
        DeclaredThen::Publish(DeclaredPublish {
            kind: "desktopRelease".into(),
            version: version.into(),
            rehearsal: false,
            channel: None,
            release_version: None,
        })
    }

    fn rehearsal(version: &str) -> DeclaredThen {
        DeclaredThen::Publish(DeclaredPublish {
            kind: "desktopRelease".into(),
            version: version.into(),
            rehearsal: true,
            channel: None,
            release_version: None,
        })
    }

    #[derive(Default)]
    struct Ledger {
        keys: Mutex<std::collections::HashMap<String, String>>,
        started: Mutex<Vec<StartRequest>>,
        fails_after_insert: Option<String>,
    }

    impl Ledger {
        fn already(key: &str) -> Self {
            let ledger = Self::default();
            ledger
                .keys
                .lock()
                .unwrap()
                .insert(key.into(), RELEASE_URI.into());
            ledger
        }

        fn start(&self, request: StartRequest) -> Result<String, String> {
            let key = request
                .start_key
                .clone()
                .expect("every accepted start is keyed");
            if let Some(uri) = self.keys.lock().unwrap().get(&key) {
                return Ok(uri.clone());
            }
            self.started.lock().unwrap().push(request);
            self.keys.lock().unwrap().insert(key, RELEASE_URI.into());
            self.fails_after_insert
                .clone()
                .map_or(Ok(RELEASE_URI.into()), Err)
        }

        fn started_by(&self, key: &str) -> Option<String> {
            self.keys.lock().unwrap().get(key).cloned()
        }
    }

    fn bump_then(then: ThenList<DeclaredThen>) -> FencedCommandAct {
        FencedCommandAct {
            sandbox: None,
            declaration: Some(DeclaredAct {
                name: "bump".into(),
                label: "Bump the version".into(),
                consequence: "lands 1.2.4".into(),
                params: vec![],
                defined_by_commit: commit('a'),
                declaration_digest: "e".repeat(64),
                lands: Some(DeclaredLands {
                    paths: vec!["package.json".into()],
                    message: "bump 1.2.4".into(),
                }),
                then: Some(then),
                action: None,
            }),
            ..act()
        }
    }

    async fn landed(orch: &Orchestrator) -> String {
        landed_act(orch, bump()).await
    }

    async fn landed_act(orch: &Orchestrator, act: FencedCommandAct) -> String {
        let (card, fenced) = filed_with(orch, act).await;
        let now_ms = chrono::Utc::now().timestamp_millis();
        let accepted = accept_as(orch, &card, device_owner(now_ms)).await.unwrap();
        let attempt = accepted.attempts[0].clone();
        dispatch_accepted(orch, &attempt.authorization_event_id)
            .await
            .unwrap();
        fenced
            .context()
            .report(
                orch,
                "landed",
                report(RequestAttemptOutcome::Done, true, true),
            )
            .await
            .unwrap();
        attempt.id
    }

    async fn chain_of(orch: &Orchestrator, parent: &str) -> store::RequestChain {
        chain_at(orch, parent, 0).await
    }

    async fn chain_at(orch: &Orchestrator, parent: &str, ordinal: u32) -> store::RequestChain {
        store::get_chain(&orch.db.local, parent, ordinal)
            .await
            .unwrap()
            .unwrap()
    }

    const RELEASE_URI: &str = "cairn://p/project/publish/pub-1";

    #[derive(Default)]
    struct Effects {
        changed: Option<String>,
        refused: Option<String>,
        ledger: Ledger,
    }

    impl Effects {
        fn started(&self) -> std::sync::MutexGuard<'_, Vec<StartRequest>> {
            self.ledger.started.lock().unwrap()
        }
    }

    #[async_trait]
    impl chain::ChainEffects for Effects {
        async fn declaration_unchanged(
            &self,
            _: &Orchestrator,
            _: &FencedCommandAct,
            _: &DeclaredAct,
        ) -> Result<(), String> {
            self.changed.clone().map_or(Ok(()), Err)
        }

        async fn start_publication(
            &self,
            _: &Orchestrator,
            project_id: &str,
            request: StartRequest,
        ) -> Result<String, String> {
            assert_eq!(project_id, "project");
            if let Some(reason) = &self.refused {
                return Err(reason.clone());
            }
            self.ledger.start(request)
        }

        async fn started_by(&self, _: &Orchestrator, key: &str) -> Result<Option<String>, String> {
            Ok(self.ledger.started_by(key))
        }
    }

    #[tokio::test]
    async fn a_then_list_files_the_rebuild_and_starts_the_release_at_the_landed_commit() {
        let orch = fixture().await;
        register(&orch, RequestKind::Rebuild);
        let parent = landed_act(
            &orch,
            bump_then(ThenList(vec![DeclaredThen::Rebuild, release("1.2.4")])),
        )
        .await;
        let effects = Effects::default();
        chain::process_with(&orch, &parent, 1, &effects)
            .await
            .unwrap();
        let publication = chain_at(&orch, &parent, 1).await;
        assert_eq!(publication.state, store::ChainState::Satisfied);
        assert_eq!(publication.child_uri.as_deref(), Some(RELEASE_URI));
        {
            let started = effects.started();
            assert_eq!(started.len(), 1);
            let start = &started[0];
            assert_eq!(start.kind.as_deref(), Some("desktopRelease"));
            assert_eq!(start.commit, Some(commit('b')));
            assert_eq!(start.version.as_deref(), Some("1.2.4"));
            assert_eq!(start.act_id.as_deref(), Some(parent.as_str()));
            assert_eq!(start.trigger, "accepted");
            assert!(!start.rehearsal);
            assert_eq!(
                start.start_key.as_deref(),
                Some(format!("chain:{parent}:1").as_str())
            );
        }
        chain::process_with(&orch, &parent, 1, &effects)
            .await
            .unwrap();
        assert_eq!(effects.started().len(), 1);
        assert_eq!(
            chain_of(&orch, &parent).await.state,
            store::ChainState::Pending
        );
        chain::process(&orch, &parent, 0).await.unwrap();
        let rebuild = chain_of(&orch, &parent).await;
        assert_eq!(rebuild.state, store::ChainState::Accepted);
        assert!(rebuild.child_request_id.is_some());
    }

    #[tokio::test]
    async fn a_changed_declaration_or_a_refused_start_refuses_the_release_chain() {
        for (effects, refusal) in [
            (
                Effects {
                    changed: Some(fenced_command::declared::DECLARATION_CHANGED.into()),
                    ..Effects::default()
                },
                "the declaration changed since this card was shown",
            ),
            (
                Effects {
                    refused: Some("no desktop targets declared".into()),
                    ..Effects::default()
                },
                "no desktop targets declared",
            ),
        ] {
            let orch = fixture().await;
            let parent = landed_act(&orch, bump_then(ThenList(vec![release("1.2.4")]))).await;
            chain::process_with(&orch, &parent, 0, &effects)
                .await
                .unwrap();
            let chain = chain_at(&orch, &parent, 0).await;
            assert_eq!(chain.state, store::ChainState::Refused);
            assert!(
                chain.refusal.as_deref().unwrap().contains(refusal),
                "{:?}",
                chain.refusal
            );
            assert!(chain.child_uri.is_none() && chain.child_request_id.is_none());
            assert!(effects.started().is_empty());
        }
    }

    #[tokio::test]
    async fn a_rehearsal_element_starts_a_shadow_release_under_its_slot_key() {
        let orch = fixture().await;
        let parent = landed_act(&orch, bump_then(ThenList(vec![rehearsal("1.2.4")]))).await;
        let effects = Effects::default();
        chain::process_with(&orch, &parent, 0, &effects)
            .await
            .unwrap();
        assert_eq!(
            chain_at(&orch, &parent, 0).await.child_uri.as_deref(),
            Some(RELEASE_URI)
        );
        let started = effects.started();
        assert_eq!(started.len(), 1);
        assert!(started[0].rehearsal);
        assert_eq!(
            started[0].start_key.as_deref(),
            Some(format!("chain:{parent}:0").as_str())
        );
    }

    #[tokio::test]
    async fn a_replayed_publication_chain_reports_the_start_its_slot_made() {
        let orch = fixture().await;
        let parent = landed_act(&orch, bump_then(ThenList(vec![release("1.2.4")]))).await;
        sql(&orch, "UPDATE request_chains SET deadline_unix_ms=1").await;
        let after = Effects {
            ledger: Ledger::already(&chain::start_key(&parent, 0)),
            ..Effects::default()
        };
        chain::process_with(&orch, &parent, 0, &after)
            .await
            .unwrap();
        let chain = chain_at(&orch, &parent, 0).await;
        assert_eq!(chain.state, store::ChainState::Satisfied);
        assert_eq!(chain.child_uri.as_deref(), Some(RELEASE_URI));
        assert!(after.started().is_empty());

        let orch = fixture().await;
        let parent = landed_act(&orch, bump_then(ThenList(vec![release("1.2.4")]))).await;
        let before = Effects::default();
        for _ in 0..2 {
            chain::process_with(&orch, &parent, 0, &before)
                .await
                .unwrap();
        }
        assert_eq!(before.started().len(), 1);
        assert_eq!(
            chain_at(&orch, &parent, 0).await.child_uri.as_deref(),
            Some(RELEASE_URI)
        );

        let orch = fixture().await;
        let parent = landed_act(&orch, bump_then(ThenList(vec![release("1.2.4")]))).await;
        let failed = Effects {
            ledger: Ledger {
                fails_after_insert: Some("the project's key is unreadable".into()),
                ..Ledger::default()
            },
            ..Effects::default()
        };
        chain::process_with(&orch, &parent, 0, &failed)
            .await
            .unwrap();
        let chain = chain_at(&orch, &parent, 0).await;
        assert_eq!(chain.state, store::ChainState::Satisfied);
        assert_eq!(chain.child_uri.as_deref(), Some(RELEASE_URI));
    }

    struct Action {
        commit: Result<String, String>,
        ledger: Ledger,
    }

    impl Action {
        fn at(commit: Result<String, String>) -> Self {
            Self {
                commit,
                ledger: Ledger::default(),
            }
        }
    }

    fn action_act(rehearsal: bool) -> FencedCommandAcceptance {
        let mut act = bump();
        act.command.clear();
        if let Some(declared) = act.declaration.as_mut() {
            declared.lands = None;
            declared.then = None;
            declared.action = Some(DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "1.2.4".into(),
                rehearsal,
                channel: None,
                release_version: None,
            });
        }
        FencedCommandAcceptance {
            act,
            witness: cairn_common::requests::ExecutorFloorWitness {
                connection_generation: 1,
                executor_build_id: "build".into(),
                boot_generation: "boot".into(),
                floor_fingerprint: "floor".into(),
                floor_measured_at_unix_ms: 1,
            },
            scratch_head: None,
        }
    }

    #[async_trait]
    impl fenced_command::consumer::ActionEffects for Action {
        async fn release_commit(
            &self,
            _: &Orchestrator,
            _: &str,
            version: &str,
        ) -> Result<String, String> {
            assert_eq!(version, "1.2.4");
            self.commit.clone()
        }

        async fn version_at(
            &self,
            _: &Orchestrator,
            _: &str,
            snapshot: &str,
        ) -> Result<String, String> {
            assert_eq!(snapshot, commit('a'));
            Ok("1.2.3".into())
        }

        async fn dev_version_at(
            &self,
            _: &Orchestrator,
            _: &str,
            snapshot: &str,
        ) -> Result<String, String> {
            assert_eq!(snapshot, commit('a'));
            Ok("1.2.4-dev.7".into())
        }

        async fn start(
            &self,
            _: &Orchestrator,
            _: &str,
            request: StartRequest,
        ) -> Result<String, String> {
            self.ledger.start(request)
        }

        async fn started_by(&self, _: &Orchestrator, key: &str) -> Result<Option<String>, String> {
            Ok(self.ledger.started_by(key))
        }
    }

    #[tokio::test]
    async fn a_dev_action_starts_the_approved_snapshot_at_its_dev_version_on_the_dev_channel() {
        let orch = fixture().await;
        let mut accepted = action_act(false);
        let declared = accepted.act.declaration.as_mut().unwrap();
        declared.action = Some(DeclaredPublish {
            kind: "desktopRelease".into(),
            version: "main".into(),
            rehearsal: false,
            channel: Some("dev".into()),
            release_version: Some("1.2.4-dev.7".into()),
        });
        let card = fenced_command::declared::card_consequence(
            &accepted.act,
            accepted.act.declaration.as_ref().unwrap(),
            "desktop",
        );
        assert!(card.contains("dev release 1.2.4-dev.7"), "{card}");
        let effects = Action::at(Ok(commit('t')));
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &effects).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        let started = effects.ledger.started.lock().unwrap();
        assert_eq!(started[0].commit, Some(commit('a')));
        assert_eq!(started[0].version.as_deref(), Some("1.2.4-dev.7"));
        assert_eq!(started[0].channel.as_deref(), Some("dev"));
        assert!(!started[0].rehearsal);
    }

    #[tokio::test]
    async fn a_dev_action_whose_snapshot_no_longer_derives_the_frozen_release_starts_nothing() {
        let orch = fixture().await;
        let mut accepted = action_act(false);
        accepted.act.declaration.as_mut().unwrap().action = Some(DeclaredPublish {
            kind: "desktopRelease".into(),
            version: "main".into(),
            rehearsal: false,
            channel: Some("dev".into()),
            release_version: Some("1.2.4-dev.6".into()),
        });
        let effects = Action::at(Ok(commit('t')));
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &effects).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert!(effects.ledger.started.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_declared_action_starts_its_release_at_the_resolved_commit_and_runs_no_cell() {
        let orch = fixture().await;
        let accepted = action_act(false);
        let effects = Action::at(Ok(commit('t')));
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &effects).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert!(report.settled && report.built_commit.is_none());
        assert_eq!(report.document["ran"], true);
        assert_eq!(report.document["cellAttemptId"], "att-1");
        assert_eq!(report.document["output"], format!("started {RELEASE_URI}"));
        {
            let started = effects.ledger.started.lock().unwrap();
            assert_eq!(started[0].commit, Some(commit('t')));
            assert_eq!(started[0].act_id.as_deref(), Some("att-1"));
            assert_eq!(started[0].trigger, "accepted");
            assert_eq!(started[0].start_key.as_deref(), Some("action:att-1"));
            assert!(!started[0].rehearsal);
        }

        let refused = Action::at(Err("there is no tag v1.2.4".into()));
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-2", &refused).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Failed);
        assert_eq!(report.document["ran"], false);
        assert!(report.document["detail"]
            .as_str()
            .unwrap()
            .contains("nothing was started: there is no tag v1.2.4"));
        assert!(refused.ledger.started.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_declared_rehearsal_action_starts_a_shadow_release() {
        let orch = fixture().await;
        let effects = Action::at(Ok(commit('t')));
        let report =
            fenced_command::consumer::perform_action(&orch, &action_act(true), "att-1", &effects)
                .await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert!(effects.ledger.started.lock().unwrap()[0].rehearsal);
    }

    #[tokio::test]
    async fn a_main_rehearsal_starts_at_the_approved_snapshot_with_its_version() {
        let orch = fixture().await;
        let mut accepted = action_act(true);
        if let Some(action) = accepted
            .act
            .declaration
            .as_mut()
            .and_then(|declared| declared.action.as_mut())
        {
            action.version = "main".into();
        }
        let effects = Action::at(Err("there is no tag v1.2.4".into()));
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &effects).await;
        assert_eq!(
            report.outcome,
            RequestAttemptOutcome::Done,
            "{}",
            report.document
        );
        let started = effects.ledger.started.lock().unwrap();
        assert_eq!(started.len(), 1);
        assert_eq!(started[0].commit, Some(commit('a')));
        assert_eq!(started[0].version.as_deref(), Some("1.2.3"));
        assert!(started[0].rehearsal);
        assert_eq!(started[0].start_key.as_deref(), Some("action:att-1"));
    }

    #[tokio::test]
    async fn a_restarted_action_reports_the_start_its_attempt_made() {
        let orch = fixture().await;
        let accepted = action_act(false);
        let after = Action {
            commit: Err("there is no tag v1.2.4".into()),
            ledger: Ledger::already("action:att-1"),
        };
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &after).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert_eq!(report.document["output"], format!("started {RELEASE_URI}"));
        assert!(after.ledger.started.lock().unwrap().is_empty());

        let before = Action::at(Ok(commit('t')));
        for _ in 0..2 {
            let report =
                fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &before).await;
            assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        }
        assert_eq!(before.ledger.started.lock().unwrap().len(), 1);

        let failed = Action {
            commit: Ok(commit('t')),
            ledger: Ledger {
                fails_after_insert: Some("the project's key is unreadable".into()),
                ..Ledger::default()
            },
        };
        let report =
            fenced_command::consumer::perform_action(&orch, &accepted, "att-1", &failed).await;
        assert_eq!(report.outcome, RequestAttemptOutcome::Done);
        assert_eq!(report.document["output"], format!("started {RELEASE_URI}"));
    }

    #[tokio::test]
    async fn a_landed_bump_accepts_its_rebuild_once_and_the_child_dispatches_through_recheck() {
        let orch = fixture().await;
        let rebuild = register(&orch, RequestKind::Rebuild);
        let parent = landed(&orch).await;
        delivery::drain_once(&orch).await.unwrap();
        let chain = chain_of(&orch, &parent).await;
        assert_eq!(chain.state, store::ChainState::Accepted);
        let child = get(&orch, chain.child_request_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(child.state, RequestState::Accepted);
        assert_eq!(child.attempts.len(), 1);
        let attempt = &child.attempts[0];
        assert_eq!(Some(&attempt.id), chain.child_attempt_id.as_ref());
        assert_eq!(attempt.acceptance.candidate_commit, Some(commit('b')));
        assert_eq!(
            attempt
                .acceptance
                .chained_from
                .as_ref()
                .unwrap()
                .parent_attempt_id,
            parent
        );
        chain::process(&orch, &parent, 0).await.unwrap();
        let again = get(&orch, &child.id).await.unwrap().unwrap();
        assert_eq!(again.attempts.len(), 1);
        dispatch_accepted(&orch, &attempt.authorization_event_id)
            .await
            .unwrap();
        assert_eq!(rebuild.contexts.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn a_chain_waits_on_an_acting_rebuild_and_is_satisfied_by_its_build() {
        let orch = fixture().await;
        let rebuild = register(&orch, RequestKind::Rebuild);
        let acting = file_rebuild(&orch, "thread-run", "ship the fix").await;
        let acting = accept_card(&orch, &acting).await.unwrap();
        dispatch_accepted(&orch, &acting.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let parent = landed(&orch).await;
        chain::process(&orch, &parent, 0).await.unwrap();
        let chain = chain_of(&orch, &parent).await;
        assert_eq!(chain.state, store::ChainState::Pending);
        let child = chain.child_request_id.clone().unwrap();

        let wakes = |orch: Orchestrator| async move {
            store::pending_outbox(&orch.db.local, 200)
                .await
                .unwrap()
                .into_iter()
                .filter(|o| o.kind == "chain")
                .count()
        };
        let before = wakes(orch.clone()).await;
        rebuild
            .context()
            .report(
                &orch,
                "built",
                report(RequestAttemptOutcome::Done, true, true),
            )
            .await
            .unwrap();
        assert_eq!(wakes(orch.clone()).await, before + 1, "settling wakes it");
        chain::process(&orch, &parent, 0).await.unwrap();
        assert_eq!(
            chain_of(&orch, &parent).await.state,
            store::ChainState::Satisfied
        );
        let card = get(&orch, &child).await.unwrap().unwrap();
        assert_eq!(card.state, RequestState::Done);
        assert!(card.attempts.is_empty(), "no chained attempt was created");
    }

    #[tokio::test]
    async fn a_chain_past_its_window_is_refused_and_its_card_stays_open() {
        let orch = fixture().await;
        register(&orch, RequestKind::Rebuild);
        let parent = landed(&orch).await;
        sql(&orch, "UPDATE request_chains SET deadline_unix_ms=1").await;
        chain::process(&orch, &parent, 0).await.unwrap();
        let chain = chain_of(&orch, &parent).await;
        assert_eq!(chain.state, store::ChainState::Refused);
        assert_eq!(chain.refusal.as_deref(), Some(chain::WINDOW_CLOSED));
        let card = get(&orch, chain.child_request_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(card.state, RequestState::Open);
    }

    #[tokio::test]
    async fn an_unavailable_rebuild_consumer_refuses_the_chain_and_leaves_its_card() {
        let orch = fixture().await;
        let parent = landed(&orch).await;
        chain::process(&orch, &parent, 0).await.unwrap();
        let chain = chain_of(&orch, &parent).await;
        assert_eq!(chain.state, store::ChainState::Refused);
        assert!(
            chain.refusal.as_deref().unwrap().contains("UNAVAILABLE"),
            "{:?}",
            chain.refusal
        );
        let child = chain
            .child_request_id
            .as_deref()
            .expect("the child is filed before the consumer is read");
        let card = get(&orch, child).await.unwrap().unwrap();
        assert_eq!(card.state, RequestState::Open);
        assert!(
            card.requesters
                .iter()
                .any(|c| c.active && c.requirements.commits == [chain.commit.clone()]),
            "{:?}",
            card.requesters
        );
    }

    #[tokio::test]
    async fn a_chain_waiting_on_a_rebuild_that_never_settles_is_refused_at_its_deadline() {
        let orch = fixture().await;
        register(&orch, RequestKind::Rebuild);
        let acting = file_rebuild(&orch, "thread-run", "ship the fix").await;
        let acting = accept_card(&orch, &acting).await.unwrap();
        dispatch_accepted(&orch, &acting.attempts[0].authorization_event_id)
            .await
            .unwrap();
        let parent = landed(&orch).await;
        let chain_wakes = |orch: Orchestrator| async move {
            store::pending_outbox(&orch.db.local, 200)
                .await
                .unwrap()
                .into_iter()
                .filter(|o| o.kind == "chain")
                .count()
        };
        delivery::drain_once(&orch).await.unwrap();
        assert_eq!(
            chain_of(&orch, &parent).await.state,
            store::ChainState::Pending
        );
        assert_eq!(chain_wakes(orch.clone()).await, 0);
        delivery::drain_once(&orch).await.unwrap();
        assert_eq!(
            chain_of(&orch, &parent).await.state,
            store::ChainState::Pending
        );
        sql(&orch, "UPDATE request_chains SET deadline_unix_ms=1").await;
        delivery::drain_once(&orch).await.unwrap();
        let chain = chain_of(&orch, &parent).await;
        assert_eq!(chain.state, store::ChainState::Refused);
        assert_eq!(chain.refusal.as_deref(), Some(chain::WINDOW_CLOSED));
        assert_eq!(chain_wakes(orch.clone()).await, 0);
        let card = get(&orch, chain.child_request_id.as_deref().unwrap())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(card.state, RequestState::Open);
    }
}

mod secret_slot_supply {
    use super::fenced_command_acceptance::device_owner;
    use super::*;
    use cairn_common::authorization::SlotConsumer;
    use cairn_common::secret_slot::{
        HttpOrigin, SecretSlotBinding, SlotConsumerSpec, SlotScope, SlotSource,
        VALUE_SHAPED_REFUSAL,
    };
    use std::collections::BTreeMap;
    use zeroize::Zeroizing;

    const ACCESS: &str = "AKIAQX7EXAMPLEKEY93";
    const SECRET: &str = "wJalrXUtnFEMI/K7MDENG+bPxRfiCYzq81Sv";
    const AUDIENCE: &str = "http://s3.bglab.lan:9000";

    async fn installed() -> Orchestrator {
        crate::config::secrets::mock_keychain::install();
        crate::security::secret_store::open_for_test();
        let orch = fixture().await;
        orch.operator_requests
            .register(Arc::new(secret_slot::SecretSlotConsumer))
            .unwrap();
        orch
    }

    fn payload(name: &str, rotate: bool) -> serde_json::Value {
        json!({
            "kind": "secret_slot",
            "rationale": "Storage backend needs the bglab S3 keys",
            "wait": false,
            "slot": {
                "name": name, "label": "bglab S3",
                "fields": [
                    {"name": "accessKeyId", "label": "Access key ID"},
                    {"name": "secretAccessKey", "label": "Secret access key"}
                ],
                "consumer": {"kind": "storage_backend"},
                "audience": AUDIENCE
            },
            "rotate": rotate
        })
    }

    async fn file_slot(orch: &Orchestrator, name: &str, rotate: bool) -> FiledOperatorRequest {
        let parsed = wait::split_filing(&payload(name, rotate)).unwrap();
        file(orch, &callback("run"), parsed.input).await.unwrap()
    }

    #[tokio::test]
    async fn a_slot_filing_reply_names_the_slot_and_carries_no_value_field() {
        let orch = installed().await;
        let filed = file_slot(&orch, "bglab-reply", false).await;
        let (text, data) = wait::filed_reply(&filed, &[]);
        assert!(
            text.contains("(secret_slot, open): waiting for the operator to fill slot `bglab-reply`; only the slot's presence comes back, never a value."),
            "{text}"
        );
        let keys: Vec<&str> = data
            .as_object()
            .unwrap()
            .keys()
            .map(String::as_str)
            .collect();
        assert_eq!(keys.len(), 5, "{data}");
        for key in ["uri", "kind", "state", "created", "joined"] {
            assert!(keys.contains(&key), "{data}");
        }
        let serialized = json!({"summary": text, "data": data}).to_string();
        for absent in [
            "accessKeyId",
            "secretAccessKey",
            "value\"",
            "values",
            "fields",
        ] {
            assert!(!serialized.contains(absent), "{absent}: {serialized}");
        }
    }

    fn binding() -> SecretSlotBinding {
        SecretSlotBinding {
            scope: SlotScope::Workspace,
            consumer: SlotConsumerSpec::StorageBackend,
            audience: Some(AUDIENCE.into()),
        }
    }

    async fn supply(
        orch: &Orchestrator,
        request: &OperatorRequest,
        secret: &str,
    ) -> Result<OperatorRequest, String> {
        supply_bound(orch, request, secret, binding()).await
    }

    async fn supply_bound(
        orch: &Orchestrator,
        request: &OperatorRequest,
        secret: &str,
        binding: SecretSlotBinding,
    ) -> Result<OperatorRequest, String> {
        let request = get(orch, &request.id).await.unwrap().unwrap();
        let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        accepted(
            secret_slot::supply(
                orch,
                secret_slot::Supply {
                    id: request.id.clone(),
                    revision: request.revision,
                    facts_version: request.facts.as_ref().unwrap().version,
                    binding,
                    source: SlotSource::Typed,
                    source_path: None,
                    security_key: None,
                    values: BTreeMap::from([
                        (
                            "accessKeyId".to_string(),
                            Zeroizing::new(ACCESS.to_string()),
                        ),
                        (
                            "secretAccessKey".to_string(),
                            Zeroizing::new(secret.to_string()),
                        ),
                    ]),
                },
                &principal,
                &appearance,
            )
            .await,
        )
    }

    #[tokio::test]
    async fn eligible_backend_slots_name_only_label_reference_and_project() {
        use crate::object_storage::{eligible_backend_slots, EligibleSlots};
        let orch = installed().await;
        let name = "s3.eligible";
        let filed = file_slot(&orch, name, false).await;
        supply(&orch, &filed.request, SECRET).await.unwrap();
        let listed = |origin: Option<&'static str>| {
            let db = orch.db.local.clone();
            async move {
                match eligible_backend_slots(&db, origin).await.unwrap() {
                    EligibleSlots::Ready(slots) => slots,
                    EligibleSlots::Unavailable(reason) => panic!("{reason}"),
                }
            }
        };
        let all = listed(None).await;
        let slot = all
            .iter()
            .find(|slot| slot.credential_ref == name)
            .expect("the supplied slot is listed");
        assert_eq!(slot.label, "bglab S3");
        assert_eq!(slot.project, None);
        let json = serde_json::to_value(slot).unwrap();
        let mut keys: Vec<_> = json.as_object().unwrap().keys().cloned().collect();
        keys.sort();
        assert_eq!(keys, ["credentialRef", "label", "project"]);
        assert!(!json.to_string().contains(SECRET) && !json.to_string().contains(ACCESS));
        assert!(listed(Some(AUDIENCE))
            .await
            .iter()
            .any(|slot| slot.credential_ref == name));
        assert!(!listed(Some("http://other.lan:9000"))
            .await
            .iter()
            .any(|slot| slot.credential_ref == name));
        assert!(
            eligible_backend_slots(&orch.db.local, Some("not an origin"))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_candidate_check_never_sends_a_slot_to_an_origin_it_is_not_granted_for() {
        let orch = installed().await;
        let name = "s3.candidate";
        let filed = file_slot(&orch, name, false).await;
        supply(&orch, &filed.request, SECRET).await.unwrap();
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let port = listener.local_addr().unwrap().port();
        let settings: crate::config::storage::StorageSettings =
            serde_json::from_value(serde_json::json!({"backend": {
                "kind": "s3", "endpoint": format!("http://127.0.0.1:{port}"), "region": "r",
                "bucket": "cairn", "pathStyle": true, "credentials": {"slot": name},
            }}))
            .unwrap();
        let checked = crate::object_storage::check(
            orch.db.local.clone(),
            &settings,
            crate::object_storage::StorageCause::orchestrator("candidate-test"),
        )
        .await;
        let error = checked.expect_err("a slot granted for another origin is refused");
        assert!(
            !error.contains(SECRET) && !error.contains(ACCESS),
            "{error}"
        );
        assert!(
            matches!(listener.accept(), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
            "nothing connected to the unbound origin"
        );
    }

    #[tokio::test]
    async fn a_timestamp_supplies_nothing_while_this_macs_key_is_active() {
        use super::security_key_acceptance::scope as key_scope;
        use crate::security::security_key_acts::test_mac_key::TestMacKey;
        let orch = installed().await;
        let name = "s3.mac-held";
        let filed = file_slot(&orch, name, false).await;
        let (_, owner) = device_owner(chrono::Utc::now().timestamp_millis());
        let key = TestMacKey::new(5)
            .enroll(&orch.db.local, &key_scope(&orch), &owner)
            .await;
        assert_eq!(
            supply(&orch, &filed.request, SECRET).await.unwrap_err(),
            crate::security::local_verification::MAC_KEY_ACTIVE_REFUSAL
        );
        assert!(
            crate::security::broker::slot::stored(&SlotScope::Workspace, name)
                .unwrap()
                .is_none()
        );
        TestMacKey::revoke(&orch.db.local, &key_scope(&orch), &key).await;
        let done = supply(&orch, &filed.request, SECRET).await.unwrap();
        assert_eq!(done.state, RequestState::Done);
    }

    fn stored(name: &str) -> cairn_secret_store::SlotMeta {
        crate::security::broker::slot::stored(&SlotScope::Workspace, name)
            .unwrap()
            .unwrap()
    }

    fn store_only(name: &str, secret: &str) {
        let machine = cairn_common::identity::PrincipalRef::Machine {
            device_id: "test".into(),
        };
        crate::security::broker::slot::store_fields(
            &SlotScope::Workspace,
            name,
            "bglab S3",
            Some(&HttpOrigin::parse(AUDIENCE).unwrap()),
            cairn_secret_store::Provenance {
                requester: None,
                supplier: Some(machine.clone()),
                supplier_appearance: None,
                writer: machine,
                supplied_at: 1,
                via: cairn_secret_store::Via::Request,
            },
            &[
                ("accessKeyId".into(), Zeroizing::new(ACCESS.into())),
                ("secretAccessKey".into(), Zeroizing::new(secret.into())),
            ],
        )
        .unwrap();
    }

    async fn bound_audience(
        orch: &Orchestrator,
        row: &cairn_db::storage::secret_slots::SecretSlotRow,
    ) -> Option<HttpOrigin> {
        let grant = crate::authorization::get_grant(&orch.db.local, &row.grant_id)
            .await
            .unwrap()
            .unwrap();
        grant
            .constraints
            .constraints
            .into_iter()
            .find_map(|constraint| match constraint {
                cairn_common::authorization::AuthorityConstraint::SlotBinding {
                    audience, ..
                } => Some(audience),
                _ => None,
            })
            .unwrap()
    }

    async fn use_slot(
        orch: &Orchestrator,
        name: &str,
        consumer: SlotConsumer,
        audience: &str,
    ) -> Result<String, String> {
        crate::security::broker::slot::resolve(
            &orch.db.local,
            &SlotScope::Workspace,
            name,
            &["secretAccessKey".to_string()],
            consumer,
            Some(HttpOrigin::parse(audience).unwrap()),
            Some("run"),
            "test",
        )
        .await
        .map(|values| {
            values
                .field("secretAccessKey")
                .unwrap()
                .expose()
                .to_string()
        })
    }

    #[tokio::test]
    async fn a_key_tap_claims_its_slot_supply_before_writing_and_settles_once() {
        use super::security_key_acceptance::{
            desktop, enroll, fido, proof_attempts, scope as key_scope, Authenticator,
        };
        use crate::security::security_key_acts::{PresentedProof, Signer};
        use cairn_db::storage::security_key_ceremonies::CeremonyId;
        use cairn_db::storage::security_key_effect_claims::{self as claims, ClaimOutcome};
        use sha2::{Digest, Sha256};

        let orch = installed().await;
        let name = "s3.keyed";
        let filed = file_slot(&orch, name, false).await;
        let [authenticator, _] = Authenticator::both();
        enroll(&orch, &authenticator).await;
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        let scope = key_scope(&orch);
        let input = |key: Option<secret_slot::SupplyKey>| secret_slot::Supply {
            id: card.id.clone(),
            revision: card.revision,
            facts_version: card.facts.as_ref().unwrap().version,
            binding: binding(),
            source: SlotSource::Typed,
            source_path: None,
            security_key: key,
            values: BTreeMap::from([
                (
                    "accessKeyId".to_string(),
                    Zeroizing::new(ACCESS.to_string()),
                ),
                (
                    "secretAccessKey".to_string(),
                    Zeroizing::new(SECRET.to_string()),
                ),
            ]),
        };
        let keyed = |presented| {
            Some(secret_slot::SupplyKey {
                scope: scope.clone(),
                presented: PresentedProof::SecurityKey(presented),
            })
        };
        let (principal, template) = desktop();
        let untouched = |orch: &Orchestrator| {
            let db = orch.db.local.clone();
            async move {
                let stored = crate::security::broker::slot::stored(&SlotScope::Workspace, name);
                let row = cairn_db::storage::secret_slots::get_slot(
                    &db,
                    crate::authorization::WORKSPACE_ID,
                    &SlotScope::Workspace,
                    name,
                )
                .await
                .unwrap();
                stored.unwrap().is_none() && row.is_none()
            }
        };

        let challenge =
            secret_slot::prepare_supply_with_key(&orch, &input(None), &scope, Signer::SecurityKey)
                .await
                .map(fido)
                .unwrap();
        let mut forged = challenge.clone();
        forged.client_data_hash = Sha256::digest(b"").into();
        let refused = secret_slot::supply(
            &orch,
            input(keyed(authenticator.tap(&forged, 1))),
            &principal,
            &template,
        )
        .await;
        assert!(refused.is_err(), "{refused:?}");
        assert!(untouched(&orch).await);
        let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
        assert!(claims::get(&orch.db.local, &scope, &id)
            .await
            .unwrap()
            .is_none());

        orch.db
            .local
            .exclusive(|c| Box::pin(async move {
                c.execute_batch("CREATE TRIGGER fail_key_proof BEFORE INSERT ON security_key_proofs BEGIN SELECT RAISE(ABORT,'injected proof failure'); END;").await?;
                Ok(())
            }))
            .await
            .unwrap();
        let challenge =
            secret_slot::prepare_supply_with_key(&orch, &input(None), &scope, Signer::SecurityKey)
                .await
                .map(fido)
                .unwrap();
        let lost = authenticator.tap(&challenge, 3);
        let failed =
            secret_slot::supply(&orch, input(keyed(lost.clone())), &principal, &template).await;
        assert!(failed.is_err(), "{failed:?}");
        sql(&orch, "DROP TRIGGER fail_key_proof").await;
        let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
        let claim = claims::get(&orch.db.local, &scope, &id).await.unwrap();
        assert_eq!(claim.unwrap().outcome, ClaimOutcome::Claimed);
        assert_eq!(stored(name).generation, 1, "the store was written");
        let unbound = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap();
        assert!(unbound.is_none());
        assert!(proof_attempts(&orch).await.is_empty());
        let card_now = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(card_now.state, RequestState::Open);
        assert!(
            secret_slot::supply(&orch, input(keyed(lost)), &principal, &template)
                .await
                .is_err()
        );
        assert_eq!(stored(name).generation, 1, "the spent tap wrote again");
        let claim = claims::get(&orch.db.local, &scope, &id).await.unwrap();
        assert_eq!(claim.unwrap().outcome, ClaimOutcome::Claimed);

        let challenge =
            secret_slot::prepare_supply_with_key(&orch, &input(None), &scope, Signer::SecurityKey)
                .await
                .map(fido)
                .unwrap();
        let presented = authenticator.tap(&challenge, 5);
        let done = accepted(
            secret_slot::supply(
                &orch,
                input(keyed(presented.clone())),
                &principal,
                &template,
            )
            .await,
        )
        .unwrap();
        assert_eq!(done.state, RequestState::Done);
        let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
        let claim = claims::get(&orch.db.local, &scope, &id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claim.outcome, ClaimOutcome::Done);
        assert_eq!(claim.act, "secret_slot_supply");
        assert_eq!(proof_attempts(&orch).await.len(), 1);
        let meta = stored(name);
        assert_eq!(meta.generation, 2);
        let supplier: AppearanceSnapshot =
            serde_json::from_value(meta.provenance.supplier_appearance.clone().unwrap()).unwrap();
        assert_eq!(
            supplier.evidence().verification.method(),
            VerificationMethod::Fido2SecurityKeyUserPresence
        );
        assert!(
            wait::render_outcome(&done).contains("security key"),
            "{}",
            wait::render_outcome(&done)
        );

        assert!(
            secret_slot::supply(&orch, input(keyed(presented)), &principal, &template)
                .await
                .is_err()
        );
        assert_eq!(stored(name).generation, 2);
        assert_eq!(proof_attempts(&orch).await.len(), 1);
    }

    #[test]
    fn a_value_shaped_filing_is_refused_in_one_sentence() {
        let mut filing = payload("s3.refused", false);
        filing["slot"]["fields"][0]["value"] = json!(ACCESS);
        assert_eq!(
            wait::split_filing(&filing).unwrap_err(),
            VALUE_SHAPED_REFUSAL
        );
    }

    #[tokio::test]
    async fn a_supply_binds_one_consumer_and_audience_and_rotation_retires_the_old_binding() {
        let orch = installed().await;
        let name = "s3.supply";
        let filed = file_slot(&orch, name, false).await;
        assert!(filed.created);
        assert_eq!(filed.request.target.as_deref(), Some(name));
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        assert!(accept_card(&orch, &card)
            .await
            .unwrap_err()
            .contains("storing"));

        let done = supply(&orch, &filed.request, SECRET).await.unwrap();
        assert_eq!(done.state, RequestState::Done);
        let resumed = wait::render_outcome(&done);
        assert!(resumed.contains("generation 1"), "{resumed}");
        assert!(
            !resumed.contains(SECRET) && !resumed.contains(ACCESS),
            "{resumed}"
        );
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(row.requester_run_id, "run");
        let meta = stored(name);
        assert_eq!(meta.slot_ref.as_str(), row.slot_ref);
        assert_eq!(meta.generation, 1);
        assert_eq!(meta.provenance.supplier, Some(device_owner(0).0));
        assert_eq!(meta.provenance.via, cairn_secret_store::Via::Request);
        assert!(meta.provenance.requester.is_some());

        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap(),
            SECRET
        );
        let refusal = crate::security::broker::slot::refusal(name);
        let mcp = SlotConsumer::McpServer {
            canonical_name: "linear".into(),
            fingerprint: cairn_packs::server_config::fingerprint_mcp_config(
                "default", None, "linear", "use", None,
            ),
        };
        for (consumer, audience) in [
            (mcp, AUDIENCE),
            (SlotConsumer::StorageBackend, "http://s3.bglab.lan:9001"),
            (SlotConsumer::StorageBackend, "https://s3.bglab.lan:9000"),
            (SlotConsumer::StorageBackend, "http://other.lan:9000"),
        ] {
            assert_eq!(
                use_slot(&orch, name, consumer, audience).await.unwrap_err(),
                refusal
            );
        }

        let again = file_slot(&orch, name, false).await;
        assert!(!again.created);
        assert_eq!(again.request.id, done.id);

        let rotate = file_slot(&orch, name, true).await;
        assert!(rotate.created);
        let replaced = supply(
            &orch,
            &rotate.request,
            "rotated-wJalrXUtnFEMI/K7MDENG+second",
        )
        .await
        .unwrap();
        assert!(wait::render_outcome(&replaced).contains("generation 2"));
        let rotated = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(rotated.slot_ref, row.slot_ref);
        assert_eq!(stored(name).generation, 2);
        let old = crate::authorization::get_grant(&orch.db.local, &row.grant_id)
            .await
            .unwrap()
            .unwrap();
        assert!(old.revoked_at.is_some());
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap(),
            "rotated-wJalrXUtnFEMI/K7MDENG+second"
        );

        store_only(name, "crashed-wJalrXUtnFEMI+third");
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap_err(),
            refusal
        );
        assert!(file_slot(&orch, name, false).await.created);

        assert_no_value_stored(&orch, &[ACCESS, SECRET]).await;
    }

    #[tokio::test]
    async fn a_double_press_stores_one_value_and_serves_the_winner() {
        let orch = installed().await;
        let name = "s3.double";
        let filed = file_slot(&orch, name, false).await;
        let first = "first-wJalrXUtnFEMI/K7MDENG+double";
        let second = "second-wJalrXUtnFEMI/K7MDENG+double";
        let (a, b) = tokio::join!(
            supply(&orch, &filed.request, first),
            supply(&orch, &filed.request, second)
        );
        assert_eq!(
            usize::from(a.is_ok()) + usize::from(b.is_ok()),
            1,
            "{a:?} {b:?}"
        );
        let winner = if a.is_ok() { first } else { second };
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap(),
            winner
        );
    }

    #[tokio::test]
    async fn two_cards_for_one_slot_never_serve_one_cards_value_under_the_others_binding() {
        let orch = installed().await;
        let name = "s3.two-cards";
        let workspace = file_slot(&orch, name, false).await;
        let mut project = payload(name, false);
        project["slot"]["scope"] = json!({"project": "project"});
        let parsed = wait::split_filing(&project).unwrap();
        let project = file(&orch, &callback("run"), parsed.input).await.unwrap();
        assert_ne!(workspace.request.id, project.request.id);
        let other = "http://s3.bglab.lan:9001";
        let mut edited = binding();
        edited.audience = Some(other.into());
        let from_workspace = "workspace-wJalrXUtnFEMI/K7MDENG+card";
        let from_project = "project-wJalrXUtnFEMI/K7MDENG+card";
        let (a, b) = tokio::join!(
            supply(&orch, &workspace.request, from_workspace),
            supply_bound(&orch, &project.request, from_project, edited)
        );
        a.unwrap();
        b.unwrap();
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(stored(name).generation, 2);
        let (live, value, dead) =
            if bound_audience(&orch, &row).await == Some(HttpOrigin::parse(other).unwrap()) {
                (other, from_project, AUDIENCE)
            } else {
                (AUDIENCE, from_workspace, other)
            };
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, live)
                .await
                .unwrap(),
            value
        );
        assert!(use_slot(&orch, name, SlotConsumer::StorageBackend, dead)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn a_revoked_slot_asked_for_again_gets_a_new_card() {
        let orch = installed().await;
        let name = "s3.revoked";
        let filed = file_slot(&orch, name, false).await;
        let done = supply(&orch, &filed.request, SECRET).await.unwrap();
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(crate::authorization::revoke_grant(
            &orch.db.local,
            &row.grant_id,
            Some("operator")
        )
        .await
        .unwrap());
        assert!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .is_err()
        );
        let again = file_slot(&orch, name, false).await;
        assert!(again.created);
        assert_ne!(again.request.id, done.id);
        assert_eq!(again.request.state, RequestState::Open);
        supply(&orch, &again.request, SECRET).await.unwrap();
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap(),
            SECRET
        );
    }

    #[tokio::test]
    async fn no_generic_path_answers_for_a_slot_even_with_its_live_grant() {
        use cairn_common::authorization::{
            AuthorityAction, AuthorityAudience, AuthorityContext, AuthorityDecision,
            AuthorityLifetimeKind, AuthorityMutation, AuthorityPlace, AuthorityPrincipal,
            AuthorityReason, AuthorityRequest, AuthorityScope, SlotUse,
        };
        let orch = installed().await;
        let name = "s3.generic";
        let filed = file_slot(&orch, name, false).await;
        supply(&orch, &filed.request, SECRET).await.unwrap();
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        let scope = AuthorityScope::new(
            AuthorityPlace::SecretSlot {
                workspace_id: crate::authorization::WORKSPACE_ID.into(),
                slot_ref: row.slot_ref.clone(),
                scope: "ws".into(),
                name: name.into(),
            },
            AuthorityAction::Run,
        );
        let bare = AuthorityRequest::new(scope.clone(), AuthorityMutation::Update, "use".into());
        let witnessed = bare.clone().with_slot_use(SlotUse {
            consumer: SlotConsumer::StorageBackend,
            audience: Some(HttpOrigin::parse(AUDIENCE).unwrap()),
            generation: 1,
        });
        let workspace = AuthorityAudience::workspace(crate::authorization::WORKSPACE_ID);
        let actors = [
            crate::authorization::AuthorityActor {
                principal: AuthorityPrincipal {
                    run_id: Some("run".into()),
                    ..Default::default()
                },
                audience: workspace.clone(),
                context: AuthorityContext {
                    audience: Some(workspace.clone()),
                    run_id: Some("run".into()),
                    ..Default::default()
                },
                db: orch.db.local.clone(),
            },
            crate::authorization::AuthorityActor {
                principal: AuthorityPrincipal {
                    actor: Some(device_owner(0).0),
                    ..Default::default()
                },
                audience: workspace.clone(),
                context: AuthorityContext {
                    audience: Some(workspace.clone()),
                    actor: Some(device_owner(0).0),
                    ..Default::default()
                },
                db: orch.db.local.clone(),
            },
        ];
        let forbidden = AuthorityDecision::Forbidden(AuthorityReason::SecretSlotUse);
        for actor in &actors {
            for request in [&bare, &witnessed] {
                assert_eq!(
                    crate::authorization::gate(actor, request).await.unwrap(),
                    forbidden
                );
                assert_eq!(
                    crate::authorization::authorize(actor, request)
                        .await
                        .unwrap(),
                    forbidden
                );
            }
            assert_eq!(
                crate::authorization::client_grant(
                    actor,
                    &scope,
                    AuthorityReason::ServedApiRemoteUse
                )
                .await
                .unwrap(),
                forbidden
            );
        }
        assert!(crate::authorization::issue_grant(
            &orch.db.local,
            crate::authorization::GrantIssue {
                request: witnessed.clone(),
                principal: AuthorityPrincipal::default(),
                audience: workspace.clone(),
                lifetime: AuthorityLifetimeKind::Standing,
                request_id: None,
                turn_id: None,
                session_id: None,
                expires_at: None,
                provenance: Default::default(),
                constraints: Default::default(),
            },
        )
        .await
        .is_err());
        assert!(crate::authorization::slot_use(
            &orch.db.local,
            &witnessed,
            Default::default(),
            None
        )
        .await
        .unwrap()
        .is_allowed());
    }

    fn local_server(script: &str) -> crate::config::mcp_servers::McpServerConfig {
        serde_json::from_value(json!({
            "command": "sh",
            "args": ["-c", script],
            "env": {"LINEAR_TOKEN": "${slot:linear.api/token}", "LOG_LEVEL": "debug"}
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn a_local_mcp_consumer_shows_what_it_runs_and_binds_only_that_configuration() {
        let orch = installed().await;
        let script = "cd ~/linear-mcp\nexec ./server.sh --stdio";
        crate::config::mcp_servers::upsert_workspace_mcp_server(
            &orch.config_dir,
            "linear",
            &local_server(script),
        )
        .unwrap();
        let filing = json!({
            "kind": "secret_slot", "rationale": "Linear needs its API token", "wait": false,
            "slot": {"name": "linear.api", "label": "Linear",
                "fields": [{"name": "token", "label": "API token"}],
                "consumer": {"kind": "mcp_server", "server": "linear"}}
        });
        let filed = file(
            &orch,
            &callback("run"),
            wait::split_filing(&filing).unwrap().input,
        )
        .await
        .unwrap();
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        let facts: cairn_common::secret_slot::SecretSlotFacts =
            serde_json::from_value(card.facts.as_ref().unwrap().document["document"].clone())
                .unwrap();
        let mcp = facts.mcp.unwrap();
        assert_eq!(mcp.origin, None);
        let runs = mcp.runs.unwrap();
        assert_eq!(runs.program, "sh");
        assert_eq!(runs.args, vec!["-c".to_string(), script.to_string()]);
        assert_eq!(runs.slot_env, vec!["LINEAR_TOKEN".to_string()]);
        assert_eq!(runs.other_env, vec!["LOG_LEVEL".to_string()]);

        let mcp_binding = SecretSlotBinding {
            scope: SlotScope::Workspace,
            consumer: SlotConsumerSpec::McpServer {
                server: "linear".into(),
            },
            audience: None,
        };
        let token = "lin_api_wJalrXUtnFEMIK7MDENGbPxRfiCY";
        let supply_token = |request: OperatorRequest| {
            let orch = orch.clone();
            let binding = mcp_binding.clone();
            async move {
                let request = get(&orch, &request.id).await.unwrap().unwrap();
                let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
                secret_slot::supply(
                    &orch,
                    secret_slot::Supply {
                        id: request.id.clone(),
                        revision: request.revision,
                        facts_version: request.facts.as_ref().unwrap().version,
                        binding,
                        source: SlotSource::Typed,
                        source_path: None,
                        security_key: None,
                        values: BTreeMap::from([(
                            "token".to_string(),
                            Zeroizing::new(token.into()),
                        )]),
                    },
                    &principal,
                    &appearance,
                )
                .await
            }
        };
        let edited = "exec ./other.sh";
        crate::config::mcp_servers::upsert_workspace_mcp_server(
            &orch.config_dir,
            "linear",
            &local_server(edited),
        )
        .unwrap();
        let AcceptOutcome::Changed { changes, .. } = supply_token(card.clone()).await.unwrap()
        else {
            panic!("a configuration other than the card's must be re-read");
        };
        assert!(changes
            .iter()
            .any(|change| change.field == materiality::FactField::SlotMcp));
        crate::config::mcp_servers::upsert_workspace_mcp_server(
            &orch.config_dir,
            "linear",
            &local_server(script),
        )
        .unwrap();
        refresh_facts(&orch, &card.id).await.unwrap();
        let outcome = supply_token(card).await.unwrap();
        assert!(
            matches!(outcome, AcceptOutcome::Accepted { .. }),
            "{outcome:?}"
        );

        let resolve = |authored: crate::config::mcp_servers::McpServerConfig| {
            let orch = orch.clone();
            async move {
                crate::security::broker::slot::resolve(
                    &orch.db.local,
                    &SlotScope::Workspace,
                    "linear.api",
                    &["token".to_string()],
                    crate::security::broker::slot::mcp_consumer("linear", &authored),
                    None,
                    None,
                    "test",
                )
                .await
                .map(|values| values.field("token").unwrap().expose().to_string())
            }
        };
        assert_eq!(resolve(local_server(script)).await.unwrap(), token);
        assert!(resolve(local_server(edited)).await.is_err());
    }

    #[tokio::test]
    async fn a_slot_grant_cannot_be_minted_through_the_generic_path() {
        let orch = installed().await;
        let grant = cairn_common::authorization::AuthorityGrant {
            id: "forged".into(),
            scope: cairn_common::authorization::AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::SecretSlot {
                    workspace_id: "default".into(),
                    slot_ref: format!("secret-store/sl_{}", "0a".repeat(16)),
                    scope: "ws".into(),
                    name: "s3.forged".into(),
                },
                cairn_common::authorization::AuthorityAction::Run,
            ),
            principal: Default::default(),
            audience: cairn_common::authorization::AuthorityAudience::workspace("default"),
            lifetime: cairn_common::authorization::AuthorityLifetime::Standing,
            constraints: Default::default(),
            provenance: Default::default(),
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        };
        assert!(
            cairn_db::storage::authority::insert_grant(&orch.db.local, &grant)
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn a_store_write_its_supply_never_recorded_is_not_filled() {
        let orch = installed().await;
        let name = "s3.orphan";
        store_only(name, "orphan-wJalrXUtnFEMI/K7MDENG+lost");
        assert!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .is_err()
        );
        let filed = file_slot(&orch, name, false).await;
        assert!(filed.created);
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        let facts: cairn_common::secret_slot::SecretSlotFacts =
            serde_json::from_value(card.facts.as_ref().unwrap().document["document"].clone())
                .unwrap();
        assert!(facts.current.is_none() && !facts.replace);
        assert_eq!(facts.next_generation, 2);
        let done = supply(&orch, &filed.request, SECRET).await.unwrap();
        assert!(wait::render_outcome(&done).contains("generation 2"));
        assert_eq!(
            use_slot(&orch, name, SlotConsumer::StorageBackend, AUDIENCE)
                .await
                .unwrap(),
            SECRET
        );
    }

    struct Watched {
        inner: Arc<dyn cairn_secret_store::SecretBackend>,
        unseals: std::sync::atomic::AtomicUsize,
        locked: std::sync::atomic::AtomicBool,
        pause: std::sync::Mutex<Option<UnsealPause>>,
    }

    type UnsealPause = (std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>);

    impl Watched {
        fn gate(&self) -> Result<(), cairn_secret_store::Unavailable> {
            if self.locked.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(cairn_secret_store::Unavailable::new(
                    "the secret store is locked until the keychain prompt is approved",
                ));
            }
            Ok(())
        }
    }

    impl cairn_secret_store::SecretBackend for Watched {
        fn state(&self) -> cairn_secret_store::StoreState {
            self.inner.state()
        }
        fn lookup(
            &self,
            locator: &cairn_secret_store::Locator,
        ) -> Result<Option<cairn_secret_store::SlotMeta>, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.inner.lookup(locator)
        }
        fn lookup_ref(
            &self,
            slot: &cairn_secret_store::SecretRef,
        ) -> Result<Option<cairn_secret_store::SlotMeta>, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.inner.lookup_ref(slot)
        }
        fn list(
            &self,
            family: cairn_secret_store::Family,
            scope: Option<&cairn_secret_store::Scope>,
        ) -> Result<Vec<cairn_secret_store::SlotMeta>, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.inner.list(family, scope)
        }
        fn presence(
            &self,
            locator: &cairn_secret_store::Locator,
        ) -> Result<cairn_secret_store::Presence, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.inner.presence(locator)
        }
        fn group_generation(&self, group: &str) -> Result<u64, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.inner.group_generation(group)
        }
        fn unseal_slot(
            &self,
            key: &cairn_secret_store::BrokerKey,
            slot: &cairn_secret_store::SecretRef,
        ) -> Result<Option<cairn_secret_store::Unsealed>, cairn_secret_store::Unavailable> {
            self.gate()?;
            self.unseals
                .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let paused = self.pause.lock().unwrap().take();
            if let Some((entered, release)) = paused {
                entered.send(()).unwrap();
                release.recv().unwrap();
            }
            self.inner.unseal_slot(key, slot)
        }
        fn put(
            &self,
            write: cairn_secret_store::SlotWrite,
            groups: &[&str],
        ) -> Result<cairn_secret_store::SlotMeta, cairn_secret_store::StoreError> {
            self.inner.put(write, groups)
        }
        fn delete(
            &self,
            locator: &cairn_secret_store::Locator,
            groups: &[&str],
        ) -> Result<bool, cairn_secret_store::StoreError> {
            self.inner.delete(locator, groups)
        }
    }

    async fn use_through(
        store: &Watched,
        orch: &Orchestrator,
        name: &str,
        audience: &str,
    ) -> Result<String, String> {
        crate::security::broker::slot::resolve_in(
            store,
            &orch.db.local,
            &SlotScope::Workspace,
            name,
            &["secretAccessKey".to_string()],
            &[],
            SlotConsumer::StorageBackend,
            Some(HttpOrigin::parse(audience).unwrap()),
            Some("run"),
            "test",
        )
        .await
        .map(|values| {
            values
                .field("secretAccessKey")
                .unwrap()
                .expose()
                .to_string()
        })
        .map_err(|error| error.to_string())
    }

    #[tokio::test]
    async fn a_use_unseals_only_once_its_grant_allows_and_a_locked_store_answers_everyone_alike() {
        use std::sync::atomic::Ordering;
        let orch = installed().await;
        let name = "s3.ordered";
        let filed = file_slot(&orch, name, false).await;
        supply(&orch, &filed.request, SECRET).await.unwrap();
        let store = Watched {
            inner: crate::security::secret_store::backend().unwrap(),
            unseals: Default::default(),
            locked: Default::default(),
            pause: Default::default(),
        };
        let elsewhere = "http://other.lan:9000";
        assert_eq!(
            use_through(&store, &orch, name, elsewhere)
                .await
                .unwrap_err(),
            crate::security::broker::slot::refusal(name)
        );
        assert_eq!(store.unseals.load(Ordering::SeqCst), 0);
        assert_eq!(
            use_through(&store, &orch, name, AUDIENCE).await.unwrap(),
            SECRET
        );
        assert_eq!(store.unseals.load(Ordering::SeqCst), 1);
        store.locked.store(true, Ordering::SeqCst);
        let granted = use_through(&store, &orch, name, AUDIENCE)
            .await
            .unwrap_err();
        let ungranted = use_through(&store, &orch, name, elsewhere)
            .await
            .unwrap_err();
        assert_eq!(granted, ungranted);
        assert!(granted.contains("locked"), "{granted}");
        assert_eq!(store.unseals.load(Ordering::SeqCst), 1);
    }

    const AWS_ACCESS: &str = "AKIAIOSFODNN7EXAMPLE";
    const AWS_SECRET: &str = "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY";
    const AWS_TOKEN: &str = "FwoGZXIvYXdzEXAMPLEtokenK7MDENGbPxRfiCYq81Sv";
    const EMPTY_SHA256: &str = "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855";
    const BROKER_LOG: &str = "cairn_core::security::broker::slot";

    impl Watched {
        fn over_process_store() -> Arc<Self> {
            Arc::new(Self {
                inner: crate::security::secret_store::backend().unwrap(),
                unseals: Default::default(),
                locked: Default::default(),
                pause: Default::default(),
            })
        }

        fn unseal_count(&self) -> usize {
            self.unseals.load(std::sync::atomic::Ordering::SeqCst)
        }
    }

    async fn supply_fields(orch: &Orchestrator, name: &str, fields: &[(&str, &str)]) {
        supply_fields_to(
            orch,
            name,
            fields,
            json!({"kind": "storage_backend"}),
            binding(),
        )
        .await
    }

    async fn supply_fields_to(
        orch: &Orchestrator,
        name: &str,
        fields: &[(&str, &str)],
        consumer: serde_json::Value,
        binding: SecretSlotBinding,
    ) {
        let filing = json!({
            "kind": "secret_slot",
            "rationale": "Storage backend needs its S3 keys",
            "wait": false,
            "slot": {
                "name": name, "label": "bglab S3",
                "fields": fields.iter().map(|(field, _)| json!({"name": field, "label": field})).collect::<Vec<_>>(),
                "consumer": consumer,
                "audience": binding.audience.clone()
            },
            "rotate": false
        });
        let filed = file(
            orch,
            &callback("run"),
            wait::split_filing(&filing).unwrap().input,
        )
        .await
        .unwrap();
        let request = get(orch, &filed.request.id).await.unwrap().unwrap();
        let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        accepted(
            secret_slot::supply(
                orch,
                secret_slot::Supply {
                    id: request.id.clone(),
                    revision: request.revision,
                    facts_version: request.facts.as_ref().unwrap().version,
                    binding,
                    source: SlotSource::Typed,
                    source_path: None,
                    security_key: None,
                    values: fields
                        .iter()
                        .map(|(field, value)| {
                            (field.to_string(), Zeroizing::new(value.to_string()))
                        })
                        .collect(),
                },
                &principal,
                &appearance,
            )
            .await,
        )
        .unwrap();
    }

    use crate::security::broker::slot::storage_use::{
        ArchiveSigner, Clock, StorageCause, StorageUse, WindowPolicy,
    };
    use crate::security::broker::slot::SlotS3Binding;
    use cairn_common::authorization::{
        PresignRecipient, SlotUseEnded, SlotUsePhase, SlotUseRecord, StorageUsePurpose,
    };

    async fn binding_in(
        orch: &Orchestrator,
        store: &Arc<Watched>,
        name: &str,
        project: Option<&str>,
        path_style: bool,
    ) -> Arc<SlotS3Binding> {
        Arc::new(
            crate::security::broker::slot::s3_binding_in(
                crate::security::broker::slot::StoreSource::Fixed(store.clone()),
                orch.db.local.clone(),
                &cairn_config::storage::CredentialSlotRef {
                    slot: name.into(),
                    project: project.map(str::to_string),
                },
                &cairn_core_base::object_storage::S3Target {
                    endpoint: url::Url::parse(AUDIENCE).unwrap(),
                    bucket: "cairn".into(),
                    region: "us-east-1".into(),
                    path_style,
                },
            )
            .await
            .unwrap(),
        )
    }

    async fn binding_for(
        orch: &Orchestrator,
        store: &Arc<Watched>,
        name: &str,
    ) -> Arc<SlotS3Binding> {
        binding_in(orch, store, name, None, true).await
    }

    fn invoker() -> cairn_common::identity::PrincipalRef {
        cairn_common::identity::PrincipalRef::Machine {
            device_id: "storage-test-desktop".into(),
        }
    }

    fn invoked() -> StorageCause {
        StorageCause::invoked(invoker())
    }

    fn checking(binding: &Arc<SlotS3Binding>) -> Arc<StorageUse> {
        binding.session(StorageUsePurpose::Check, invoked())
    }

    fn presigning(binding: &Arc<SlotS3Binding>) -> Arc<StorageUse> {
        binding.session(StorageUsePurpose::Presign, invoked())
    }

    fn recipient() -> PresignRecipient {
        PresignRecipient::Principal(cairn_common::identity::PrincipalRef::Human {
            issuer: "https://auth.cairn.test".into(),
            subject: "reader-1".into(),
            organization: None,
        })
    }

    fn clock_at(start: i64) -> (Arc<std::sync::atomic::AtomicI64>, Clock) {
        let now = Arc::new(std::sync::atomic::AtomicI64::new(start));
        let read = now.clone();
        (
            now,
            Arc::new(move || read.load(std::sync::atomic::Ordering::SeqCst)),
        )
    }

    fn advance(clock: &std::sync::atomic::AtomicI64, ms: i64) {
        clock.fetch_add(ms, std::sync::atomic::Ordering::SeqCst);
    }

    const MINUTE_MS: i64 = 60_000;

    fn policy(max_uses: u64) -> WindowPolicy {
        WindowPolicy {
            max_uses,
            ..WindowPolicy::PRODUCTION
        }
    }

    fn get_object(url: &str) -> cairn_storage::signing::SignableS3Request {
        let mut headers = reqwest::header::HeaderMap::new();
        headers.insert("range", "bytes=0-9".parse().unwrap());
        cairn_storage::signing::SignableS3Request {
            method: reqwest::Method::GET,
            url: url::Url::parse(url).unwrap(),
            region: "us-east-1".into(),
            headers,
            payload_sha256: EMPTY_SHA256.into(),
            payload_len: 0,
            signing_time: std::time::UNIX_EPOCH + std::time::Duration::from_secs(1_369_353_600),
        }
    }

    fn put_object(key: &str, len: u64) -> cairn_storage::signing::SignableS3Request {
        cairn_storage::signing::SignableS3Request {
            method: reqwest::Method::PUT,
            payload_len: len,
            ..get_object(&format!("{AUDIENCE}/cairn/{key}"))
        }
    }

    fn presign_get(
        url: &str,
        ttl: std::time::Duration,
    ) -> cairn_storage::signing::PresignS3Request {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap()
            .as_secs();
        cairn_storage::signing::PresignS3Request {
            upload_part: None,
            method: reqwest::Method::GET,
            url: url::Url::parse(url).unwrap(),
            region: "us-east-1".into(),
            signing_time: std::time::UNIX_EPOCH + std::time::Duration::from_secs(now),
            ttl,
        }
    }

    fn credentials<'a>(
        access: &'a str,
        secret: &'a str,
        token: Option<&'a str>,
    ) -> cairn_storage::signing::SigningCredentials<'a> {
        cairn_storage::signing::SigningCredentials::new(access, secret, token).unwrap()
    }

    fn authorization_with(
        access: &str,
        secret: &str,
        token: Option<&str>,
        request: &cairn_storage::signing::SignableS3Request,
    ) -> String {
        cairn_storage::signing::sign_request_with(&credentials(access, secret, token), request)
            .unwrap()
            .into_headers()["authorization"]
            .to_str()
            .unwrap()
            .to_string()
    }

    async fn journal_rows(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt("SELECT COUNT(*) FROM authorization_events", (), |row| {
                cairn_core_base::storage::RowExt::i64(row, 0)
            })
            .await
            .unwrap()
            .unwrap()
    }

    async fn journal_snapshot(orch: &Orchestrator) -> Vec<String> {
        use cairn_core_base::storage::RowExt;
        orch.db
            .local
            .query_all(
                "SELECT id, scope_json, summary, outcome, reason, principal_json, grant_id, \
                 decided_at, slot_use_json FROM authorization_events ORDER BY rowid",
                (),
                |row| {
                    Ok(format!(
                        "{:?}",
                        (
                            row.text(0)?,
                            row.text(1)?,
                            row.text(2)?,
                            row.text(3)?,
                            row.text(4)?,
                            row.text(5)?,
                            row.opt_text(6)?,
                            row.i64(7)?,
                            row.opt_text(8)?,
                        )
                    ))
                },
            )
            .await
            .unwrap()
    }

    fn assert_appended(before: &[String], after: &[String]) {
        assert!(after.len() >= before.len(), "rows disappeared");
        assert_eq!(&after[..before.len()], before, "an earlier row changed");
    }

    #[derive(Debug)]
    struct UseRow {
        outcome: String,
        principal: serde_json::Value,
        grant_id: Option<String>,
        record: Option<SlotUseRecord>,
    }

    impl UseRow {
        fn record(&self) -> &SlotUseRecord {
            self.record
                .as_ref()
                .expect("a storage use journals its record")
        }

        fn phase(&self) -> SlotUsePhase {
            self.record().phase
        }
    }

    async fn storage_uses(orch: &Orchestrator, name: &str) -> Vec<UseRow> {
        use cairn_core_base::storage::RowExt;
        orch.db
            .local
            .query_all(
                "SELECT outcome, principal_json, grant_id, slot_use_json FROM authorization_events \
                 WHERE summary LIKE ?1 ORDER BY rowid",
                (format!("use secret slot {name} (storage_backend %"),),
                |row| {
                    Ok(UseRow {
                        outcome: row.text(0)?,
                        principal: serde_json::from_str(&row.text(1)?).unwrap(),
                        grant_id: row.opt_text(2)?,
                        record: row
                            .opt_text(3)?
                            .map(|json| serde_json::from_str(&json).unwrap()),
                    })
                },
            )
            .await
            .unwrap()
    }

    fn windows(rows: &[UseRow]) -> Vec<&cairn_common::authorization::SlotUseWindow> {
        rows.iter()
            .filter_map(|row| row.record().window.as_ref())
            .collect()
    }

    fn principal_of(actor: cairn_common::identity::PrincipalRef) -> serde_json::Value {
        serde_json::to_value(cairn_common::authorization::AuthorityPrincipal {
            actor: Some(actor),
            ..Default::default()
        })
        .unwrap()
    }

    async fn revoke_slot(orch: &Orchestrator, name: &str) {
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            name,
        )
        .await
        .unwrap()
        .unwrap();
        assert!(crate::authorization::revoke_grant(
            &orch.db.local,
            &row.grant_id,
            Some("operator")
        )
        .await
        .unwrap());
    }

    async fn supplied(orch: &Orchestrator, name: &str, secret: &str) {
        let filed = file_slot(orch, name, false).await;
        supply(orch, &filed.request, secret).await.unwrap();
    }

    async fn rotate(orch: &Orchestrator, name: &str, secret: &str) {
        let filed = file_slot(orch, name, true).await;
        supply(orch, &filed.request, secret).await.unwrap();
    }

    #[tokio::test]
    async fn a_check_signs_for_its_bound_origin_as_one_act() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.signs";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let check = checking(&binding);
        let request = get_object(&format!("{AUDIENCE}/cairn/test.txt"));
        let headers = check.sign_request(&request).await.unwrap().into_headers();
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            authorization_with(AWS_ACCESS, AWS_SECRET, None, &request)
        );
        assert!(headers.get("x-amz-security-token").is_none());
        assert_eq!(store.unseal_count(), 1);
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].phase(), SlotUsePhase::Act);
        assert_eq!(uses[0].record().purpose, StorageUsePurpose::Check);
        assert_eq!(uses[0].outcome, "allowed_by_grant");
        assert!(uses[0].grant_id.is_some());
        assert_eq!(uses[0].principal, principal_of(invoker()));
        check.sign_request(&request).await.unwrap();
        check.finish().await;
        assert_eq!(storage_uses(&orch, name).await.len(), 1);

        let presign = presign_get(
            &format!("{AUDIENCE}/cairn/blobs/key"),
            std::time::Duration::from_secs(60),
        );
        let url = presigning(&binding)
            .presign(&presign, recipient())
            .await
            .unwrap();
        let direct = cairn_storage::signing::presign_url_with(
            &credentials(AWS_ACCESS, AWS_SECRET, None),
            &presign,
        )
        .unwrap();
        assert_eq!(url.expose().unwrap(), direct.expose().unwrap());
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 2);
        assert_eq!(uses[1].record().purpose, StorageUsePurpose::Presign);
        assert_eq!(uses[1].record().recipient, Some(recipient()));
    }

    #[tokio::test]
    async fn another_origin_port_or_scheme_is_refused_before_lookup() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.origins";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        crate::log_capture::capture_log(BROKER_LOG);
        let store = Watched::over_process_store();
        let path_style = binding_in(&orch, &store, name, None, true).await;
        let hosted = binding_in(&orch, &store, name, None, false).await;
        let drain = path_style.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("origin-test"),
        );
        drain.sign_request(&put_object("opened", 1)).await.unwrap();
        let unseals = store.unseal_count();
        store
            .locked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let before = journal_rows(&orch).await;
        let refused = Some(SignerError::Denied(crate::security::broker::slot::refusal(
            name,
        )));
        let presigner = presigning(&path_style);
        let hosted_presigner = presigning(&hosted);
        for (session, presigner, url) in [
            (
                &drain,
                &presigner,
                "http://other.lan:9000/cairn/hidden-object-key",
            ),
            (
                &drain,
                &presigner,
                "http://s3.bglab.lan:9001/cairn/hidden-object-key",
            ),
            (
                &drain,
                &presigner,
                "https://s3.bglab.lan:9000/cairn/hidden-object-key",
            ),
            (
                &drain,
                &presigner,
                "http://cairn.s3.bglab.lan:9000/hidden-object-key",
            ),
            (
                &checking(&hosted),
                &hosted_presigner,
                "http://s3.bglab.lan:9000/cairn/hidden-object-key",
            ),
        ] {
            assert_eq!(
                session.sign_request(&get_object(url)).await.err(),
                refused,
                "{url}"
            );
            let presign = presign_get(url, std::time::Duration::from_secs(60));
            assert_eq!(
                presigner.presign(&presign, recipient()).await.err(),
                refused,
                "{url}"
            );
        }
        let mut elsewhere = get_object(&format!("{AUDIENCE}/cairn/hidden-object-key"));
        elsewhere.region = "eu-west-1".into();
        assert_eq!(drain.sign_request(&elsewhere).await.err(), refused);
        assert_eq!(store.unseal_count(), unseals);
        assert_eq!(journal_rows(&orch).await, before);
        let logged = crate::log_capture::captured_log(BROKER_LOG);
        assert!(
            logged
                .iter()
                .any(|line| line.contains(name) && line.contains("other.lan:9000")),
            "{logged:?}"
        );
        assert!(
            !logged.iter().any(|line| line.contains("hidden-object-key")),
            "{logged:?}"
        );
    }

    #[tokio::test]
    async fn signing_is_bound_to_the_bucket_and_presigning_to_one_object() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.bounds";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let check = checking(&binding);
        let presigner = presigning(&binding);
        let refused = Some(SignerError::Denied(crate::security::broker::slot::refusal(
            name,
        )));
        let minute = std::time::Duration::from_secs(60);
        for url in [
            format!("{AUDIENCE}/other-bucket/key"),
            format!("{AUDIENCE}/cairnx/key"),
        ] {
            assert_eq!(
                check.sign_request(&get_object(&url)).await.err(),
                refused,
                "{url}"
            );
            assert_eq!(
                presigner
                    .presign(&presign_get(&url, minute), recipient())
                    .await
                    .err(),
                refused,
                "{url}"
            );
        }
        for url in [
            format!("{AUDIENCE}/cairn/"),
            format!("{AUDIENCE}/cairn"),
            format!("{AUDIENCE}/cairn/?list-type=2&prefix="),
            format!("{AUDIENCE}/cairn/key?uploads"),
        ] {
            assert_eq!(
                presigner
                    .presign(&presign_get(&url, minute), recipient())
                    .await
                    .err(),
                refused,
                "{url}"
            );
        }
        assert_eq!(store.unseal_count(), 0);
        let listing = get_object(&format!("{AUDIENCE}/cairn/?list-type=2&max-keys=1&prefix="));
        assert!(check.sign_request(&listing).await.is_ok());
        assert_eq!(store.unseal_count(), 1);

        let hosted = binding_in(&orch, &store, name, None, false).await;
        let root = presign_get("http://cairn.s3.bglab.lan:9000/", minute);
        assert_eq!(
            presigning(&hosted).presign(&root, recipient()).await.err(),
            refused
        );
    }

    #[tokio::test]
    async fn an_already_expired_presign_is_refused() {
        use cairn_storage::signing::SignerError;
        let orch = installed().await;
        let name = "s3.expired";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let mut stale = presign_get(
            &format!("{AUDIENCE}/cairn/key"),
            std::time::Duration::from_secs(60),
        );
        stale.signing_time -= std::time::Duration::from_secs(120);
        assert_eq!(
            presigning(&binding)
                .presign(&stale, recipient())
                .await
                .err(),
            Some(SignerError::Expired)
        );
        assert_eq!(store.unseal_count(), 0);
    }

    #[tokio::test]
    async fn a_presign_names_its_recipient_or_is_refused_first() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.recipient";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let presigner = presigning(&binding);
        let request = presign_get(
            &format!("{AUDIENCE}/cairn/key"),
            std::time::Duration::from_secs(60),
        );
        store
            .locked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let nobody = PresignRecipient::Principal(cairn_common::identity::PrincipalRef::Human {
            issuer: String::new(),
            subject: String::new(),
            organization: None,
        });
        assert_eq!(
            presigner.presign(&request, nobody).await.err(),
            Some(SignerError::InvalidRequest("presign recipient"))
        );
        assert_eq!(
            presigner.presign_url(&request).await.err(),
            Some(SignerError::InvalidRequest("presign names a recipient"))
        );
        assert_eq!(
            checking(&binding)
                .presign(&request, recipient())
                .await
                .err(),
            Some(SignerError::InvalidRequest("presign is its own purpose"))
        );
        assert!(storage_uses(&orch, name).await.is_empty());
        store
            .locked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        let other = PresignRecipient::Principal(invoker());
        presigner.presign(&request, recipient()).await.unwrap();
        presigner.presign(&request, other.clone()).await.unwrap();
        let uses = storage_uses(&orch, name).await;
        let recipients: Vec<_> = uses
            .iter()
            .map(|row| row.record().recipient.clone())
            .collect();
        assert_eq!(recipients, [Some(recipient()), Some(other)]);
        assert!(uses.iter().all(|row| row.phase() == SlotUsePhase::Act));
        assert_ne!(uses[0].record().operation_id, uses[1].record().operation_id);
    }

    #[tokio::test]
    async fn a_bucket_upload_presigns_only_its_staging_key_for_the_uploading_run() {
        use cairn_common::authorization::AuthorityMutation;
        let orch = installed().await;
        let name = "s3.buckets";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let urls = cairn_storage::s3::S3Backend::new(
            url::Url::parse(AUDIENCE).unwrap(),
            "cairn".into(),
            "us-east-1".into(),
            true,
            checking(&binding),
            cairn_storage::s3::S3Options::default(),
        )
        .unwrap();
        let store = Arc::new(crate::buckets::BucketBlobStore::s3(
            urls,
            "tenant/buckets/",
            binding,
        ));
        sql(
            &orch,
            "INSERT INTO buckets(id,project_id,thread_id,name,max_bytes,retention_policy_json,sensitivity,
               created_by_principal_json,created_by_appearance_json,approved_request_id,created_at)
             VALUES('bucket','project','thread','data',1000,'{\"supersededBlobRetentionDays\":1}','internal','{}','{}','request',1)",
        )
        .await;
        let actor = crate::buckets::BucketActor::from_request(&orch, &callback("thread-run"))
            .await
            .unwrap();
        let service = crate::buckets::BucketService::new(&orch, store);
        let grant = service
            .begin_upload(
                &actor,
                "bucket",
                &cairn_common::buckets::BucketPath::parse("a.bin").unwrap(),
                AuthorityMutation::Create,
                &"ab".repeat(32),
                12,
                None,
            )
            .await
            .unwrap();
        let crate::buckets::Transfer::Presigned { method, url } = &grant.transfer else {
            panic!("expected a presigned PUT, got {:?}", grant.transfer);
        };
        assert_eq!(*method, "PUT");
        let url = url.expose().unwrap();
        assert_eq!(
            url.path(),
            format!("/cairn/tenant/buckets/staging/{}", grant.upload_id)
        );
        assert!(!url.path().contains("blobs/sha256"));
        assert!(url.query_pairs().any(|(key, _)| key == "X-Amz-Signature"));

        let uses = storage_uses(&orch, name).await;
        let presign = uses.last().unwrap();
        assert_eq!(presign.phase(), SlotUsePhase::Act);
        assert_eq!(presign.record().purpose, StorageUsePurpose::Presign);
        assert_eq!(
            presign.record().recipient,
            Some(PresignRecipient::Principal(actor.principal().clone()))
        );
        let issued = orch
            .db
            .local
            .query_opt_text(
                "SELECT scope_json FROM object_grant_events WHERE kind = 'issued' AND grant_id = ?1",
                (grant.upload_id.clone(),),
            )
            .await
            .unwrap()
            .unwrap();
        let scope: serde_json::Value = serde_json::from_str(&issued).unwrap();
        assert_eq!(scope["method"], "PUT");
        assert_eq!(scope["path"], "a.bin");

        let minted = service
            .transfer_ticket(
                &actor,
                &grant.upload_id,
                crate::buckets::TicketTarget::Upload {
                    upload_id: grant.upload_id.clone(),
                },
                grant.transfer,
                "cairn://p/project/devops/buckets/data/a.bin",
            )
            .await
            .unwrap();
        assert!(minted.url.is_none());
        let redeemed = service
            .redeem_presigned_ticket(&minted.token, &grant.upload_id, "PUT", &actor)
            .unwrap();
        assert_eq!(
            redeemed.path(),
            format!("/cairn/tenant/buckets/staging/{}", grant.upload_id)
        );
        let mut scrubbed = redeemed.as_str().to_string();
        crate::security::Sanitizer::exact().text_in_place(&mut scrubbed);
        assert_ne!(
            scrubbed,
            redeemed.as_str(),
            "the registry holds the signature"
        );
        let delivered = crate::security::ObservedSafe::observe_delivering(
            json!({"method": "PUT", "url": crate::security::GRANT_DELIVERY_SLOT}).to_string(),
            crate::security::DeliveredGrant::new(redeemed.clone()),
        )
        .unwrap()
        .into_inner();
        let delivered: serde_json::Value = serde_json::from_str(&delivered).unwrap();
        assert_eq!(delivered["url"], redeemed.as_str());
    }

    #[tokio::test]
    async fn no_grant_or_an_mcp_grant_is_the_fixed_sentence() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let store = Watched::over_process_store();
        let request = get_object(&format!("{AUDIENCE}/cairn/key"));
        let never = "s3.never";
        assert_eq!(
            checking(&binding_for(&orch, &store, never).await)
                .sign_request(&request)
                .await
                .err(),
            Some(SignerError::Denied(crate::security::broker::slot::refusal(
                never
            )))
        );
        let name = "s3.mcp-bound";
        let server = "bglab-s3";
        crate::config::mcp_servers::upsert_workspace_mcp_server(
            &orch.config_dir,
            server,
            &remote_server(name, AUDIENCE),
        )
        .unwrap();
        supply_fields_to(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
            json!({"kind": "mcp_server", "server": server}),
            SecretSlotBinding {
                scope: SlotScope::Workspace,
                consumer: SlotConsumerSpec::McpServer {
                    server: server.into(),
                },
                audience: Some(AUDIENCE.into()),
            },
        )
        .await;
        assert_eq!(
            checking(&binding_for(&orch, &store, name).await)
                .sign_request(&request)
                .await
                .err(),
            Some(SignerError::Denied(crate::security::broker::slot::refusal(
                name
            )))
        );
        assert_eq!(store.unseal_count(), 0);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn rotation_between_grant_and_unseal_reopens_the_archive_session() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.rotating";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("rotation-test"),
        );
        let (entered, entered_rx) = std::sync::mpsc::channel();
        let (release, release_rx) = std::sync::mpsc::channel();
        *store.pause.lock().unwrap() = Some((entered, release_rx));
        let url = format!("{AUDIENCE}/cairn/key");
        let first = {
            let signer = signer.clone();
            let url = url.clone();
            cairn_common::task::spawn(async move {
                signer
                    .sign_request(&get_object(&url))
                    .await
                    .map(|signed| signed.into_headers())
            })
        };
        tokio::task::spawn_blocking(move || entered_rx.recv().unwrap())
            .await
            .unwrap();
        let rotated = "rotated-wJalrXUtnFEMI/K7MDENG+signer";
        rotate(&orch, name, rotated).await;
        release.send(()).unwrap();
        let headers = first.await.unwrap().unwrap();
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            authorization_with(ACCESS, rotated, None, &get_object(&url))
        );
        let ended: Vec<_> = windows(&storage_uses(&orch, name).await)
            .iter()
            .map(|w| w.ended)
            .collect();
        assert_eq!(ended, [Some(SlotUseEnded::Superseded)]);
    }

    #[tokio::test]
    async fn a_locked_store_answers_granted_and_ungranted_alike() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.locked";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let granted = checking(&binding_in(&orch, &store, name, None, true).await);
        let ungranted = binding_in(&orch, &store, name, Some("project"), true).await;
        let request = get_object(&format!("{AUDIENCE}/cairn/key"));
        assert!(matches!(
            checking(&ungranted).sign_request(&request).await.err(),
            Some(SignerError::Denied(_))
        ));
        store
            .locked
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let before = journal_rows(&orch).await;
        let a = granted.sign_request(&request).await.err();
        let b = checking(&ungranted).sign_request(&request).await.err();
        assert_eq!(a, b);
        let Some(SignerError::Unavailable(reason)) = a else {
            panic!("expected the store's reason, got {a:?}");
        };
        assert!(reason.contains("locked"), "{reason}");
        assert_eq!(journal_rows(&orch).await, before);
        assert_eq!(store.unseal_count(), 0);
        store
            .locked
            .store(false, std::sync::atomic::Ordering::SeqCst);
        assert!(granted.sign_request(&request).await.is_ok());
    }

    #[tokio::test]
    async fn a_presigned_url_is_scrubbed_while_it_lives() {
        use crate::security::broker::slot::presigned;
        use crate::security::registry::registry;
        use cairn_storage::signing::SignerError;
        let orch = installed().await;
        let name = "s3.presigned";
        supply_fields(
            &orch,
            name,
            &[("accessKeyId", AWS_ACCESS), ("secretAccessKey", AWS_SECRET)],
        )
        .await;
        let store = Watched::over_process_store();
        let presigner = presigning(&binding_for(&orch, &store, name).await);
        for ttl in [0, 901] {
            let request = presign_get(
                &format!("{AUDIENCE}/cairn/a"),
                std::time::Duration::from_secs(ttl),
            );
            assert_eq!(
                presigner.presign(&request, recipient()).await.err(),
                Some(SignerError::InvalidTtl)
            );
        }
        assert_eq!(store.unseal_count(), 0);
        let mut urls = Vec::new();
        for (key, ttl) in [("a", 60), ("b", 120)] {
            let request = presign_get(
                &format!("{AUDIENCE}/cairn/{key}"),
                std::time::Duration::from_secs(ttl),
            );
            urls.push(presigner.presign(&request, recipient()).await.unwrap());
        }
        let signature = |url: &cairn_storage::signing::PresignedUrl| {
            url.expose()
                .unwrap()
                .query_pairs()
                .find(|(key, _)| key == "X-Amz-Signature")
                .unwrap()
                .1
                .into_owned()
        };
        let scrubbed = |text: &str| crate::security::Sanitizer::exact().text(text).into_owned();
        for url in &urls {
            let text = url.expose().unwrap().to_string();
            assert!(!scrubbed(&text).contains(&signature(url)), "{text}");
        }
        let id = presigned::id(&SlotScope::Workspace, name);
        let held = registry()
            .metadata()
            .into_iter()
            .find(|entry| entry.id == id)
            .unwrap();
        assert_eq!(held.values, 2);
        let last = urls.iter().map(|url| url.expires_at()).max().unwrap();
        presigned::prune(last + presigned::GRACE + std::time::Duration::from_secs(1));
        assert!(!registry().metadata().iter().any(|entry| entry.id == id));
        let text = urls[0].expose().unwrap().to_string();
        assert!(scrubbed(&text).contains(&signature(&urls[0])));
    }

    #[tokio::test]
    async fn the_session_token_is_optional_and_the_secret_key_is_not() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let store = Watched::over_process_store();
        let request = get_object(&format!("{AUDIENCE}/cairn/key"));
        let with = "s3.with-token";
        supply_fields(
            &orch,
            with,
            &[
                ("accessKeyId", AWS_ACCESS),
                ("secretAccessKey", AWS_SECRET),
                ("sessionToken", AWS_TOKEN),
            ],
        )
        .await;
        let headers = checking(&binding_for(&orch, &store, with).await)
            .sign_request(&request)
            .await
            .unwrap()
            .into_headers();
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            authorization_with(AWS_ACCESS, AWS_SECRET, Some(AWS_TOKEN), &request)
        );
        assert_eq!(headers["x-amz-security-token"], AWS_TOKEN);

        let without = "s3.without-token";
        supplied(&orch, without, SECRET).await;
        let headers = checking(&binding_for(&orch, &store, without).await)
            .sign_request(&request)
            .await
            .unwrap()
            .into_headers();
        assert!(headers.get("x-amz-security-token").is_none());

        let missing = "s3.no-secret";
        supply_fields(&orch, missing, &[("accessKeyId", AWS_ACCESS)]).await;
        let unseals = store.unseal_count();
        assert_eq!(
            checking(&binding_for(&orch, &store, missing).await)
                .sign_request(&request)
                .await
                .err(),
            Some(SignerError::Denied(crate::security::broker::slot::refusal(
                missing
            )))
        );
        assert_eq!(store.unseal_count(), unseals);
    }

    #[tokio::test]
    async fn the_opening_row_precedes_the_first_request_and_survives_a_crash() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.window-open";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let drain = binding.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("crash-test"),
        );
        assert!(storage_uses(&orch, name).await.is_empty());
        drain.sign_request(&put_object("a", 1)).await.unwrap();
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].phase(), SlotUsePhase::Open);
        assert_eq!(uses[0].outcome, "allowed_by_grant");
        assert!(uses[0].grant_id.is_some());
        for key in ["b", "c"] {
            drain.sign_request(&put_object(key, 1)).await.unwrap();
        }
        std::mem::forget(drain);
        assert_eq!(storage_uses(&orch, name).await.len(), 1);
    }

    #[tokio::test]
    async fn windows_close_at_the_use_cap_and_count_what_they_covered() {
        use cairn_storage::signing::S3RequestSigner;
        use sha2::Digest;
        assert_eq!(
            (
                WindowPolicy::PRODUCTION.max_age,
                WindowPolicy::PRODUCTION.max_uses
            ),
            (std::time::Duration::from_secs(15 * 60), 10_000)
        );
        let orch = installed().await;
        let name = "s3.window-cap";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let start = 1_800_000_000_000;
        let (clock, read) = clock_at(start);
        let drain = binding.session_with(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("cap-test"),
            policy(3),
            read,
        );
        let mut snapshot = journal_snapshot(&orch).await;
        for i in 1..=7u64 {
            drain
                .sign_request(&put_object(&format!("k{i}"), i * 10))
                .await
                .unwrap();
            advance(&clock, 1_000);
            let after = journal_snapshot(&orch).await;
            assert_appended(&snapshot, &after);
            snapshot = after;
        }
        drain.finish().await;
        assert_appended(&snapshot, &journal_snapshot(&orch).await);
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 4, "{uses:?}");
        let operation = &uses[0].record().operation_id;
        assert!(
            uses.iter()
                .all(|row| &row.record().operation_id == operation
                    && row.grant_id == uses[0].grant_id)
        );
        let digest = |keys: &[&str]| format!("{:x}", sha2::Sha256::digest(keys.join("\n")));
        let at = |i: i64| start + (i - 1) * 1_000;
        let windows = windows(&uses);
        let shape: Vec<_> = windows
            .iter()
            .map(|w| {
                (
                    w.seq,
                    w.use_count,
                    w.object_count,
                    w.bytes,
                    w.window_start_ms,
                    w.window_end_ms,
                    w.first_key.clone(),
                    w.last_key.clone(),
                    w.keys_sha256.clone(),
                    w.is_final,
                    w.ended,
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                (
                    1,
                    3,
                    3,
                    60,
                    at(1),
                    at(3),
                    Some("k1".to_string()),
                    Some("k3".to_string()),
                    digest(&["k1", "k2", "k3"]),
                    false,
                    None
                ),
                (
                    2,
                    3,
                    3,
                    150,
                    at(4),
                    at(6),
                    Some("k4".to_string()),
                    Some("k6".to_string()),
                    digest(&["k4", "k5", "k6"]),
                    false,
                    None
                ),
                (
                    3,
                    1,
                    1,
                    70,
                    at(7),
                    at(7),
                    Some("k7".to_string()),
                    Some("k7".to_string()),
                    digest(&["k7"]),
                    true,
                    Some(SlotUseEnded::Finished)
                ),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn windows_close_at_their_age_and_while_idle_only_with_uses() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.window-age";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let (clock, read) = clock_at(1_800_000_000_000);
        let aged = binding.session_with(
            StorageUsePurpose::ArchiveRead,
            StorageCause::orchestrator("age-test"),
            WindowPolicy::PRODUCTION,
            read.clone(),
        );
        aged.sign_request(&get_object(&format!("{AUDIENCE}/cairn/a")))
            .await
            .unwrap();
        advance(&clock, 15 * MINUTE_MS);
        aged.sign_request(&get_object(&format!("{AUDIENCE}/cairn/b")))
            .await
            .unwrap();
        aged.flush().await;
        let windows_now = |rows: Vec<UseRow>| {
            rows.iter()
                .filter_map(|row| row.record().window.clone())
                .map(|w| (w.seq, w.use_count, w.first_key))
                .collect::<Vec<_>>()
        };
        assert_eq!(
            windows_now(storage_uses(&orch, name).await),
            [(1, 1, Some("a".to_string()))]
        );
        aged.finish().await;

        let idle_name = "s3.window-idle";
        supplied(&orch, idle_name, SECRET).await;
        let idle_binding = binding_for(&orch, &store, idle_name).await;
        let idle = idle_binding.session_with(
            StorageUsePurpose::ArchiveWrite,
            StorageCause::orchestrator("idle-test"),
            WindowPolicy {
                idle_check: std::time::Duration::from_millis(20),
                ..WindowPolicy::PRODUCTION
            },
            read,
        );
        idle.sign_request(&put_object("x", 5)).await.unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
        assert_eq!(
            storage_uses(&orch, idle_name).await.len(),
            1,
            "not aged yet"
        );
        advance(&clock, 15 * MINUTE_MS);
        let mut closed = Vec::new();
        for _ in 0..100 {
            closed = windows_now(storage_uses(&orch, idle_name).await);
            if !closed.is_empty() {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        assert_eq!(closed, [(1, 1, Some("x".to_string()))]);
        advance(&clock, 60 * MINUTE_MS);
        tokio::time::sleep(std::time::Duration::from_millis(300)).await;
        assert_eq!(storage_uses(&orch, idle_name).await.len(), 2);
        let unused = idle_binding.session(
            StorageUsePurpose::ArchiveRead,
            StorageCause::orchestrator("idle-test"),
        );
        unused.finish().await;
        assert_eq!(storage_uses(&orch, idle_name).await.len(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_windows_are_numbered_uniquely_and_count_every_use() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.window-concurrent";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let drain = binding.session_with(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("concurrency-test"),
            policy(5),
            crate::security::broker::slot::storage_use::wall_clock(),
        );
        let tasks: Vec<_> = (0..32)
            .map(|task| {
                let drain = drain.clone();
                cairn_common::task::spawn(async move {
                    let mut i = task;
                    while i < 200 {
                        drain
                            .sign_request(&put_object(&format!("o{i}"), 1))
                            .await
                            .unwrap();
                        i += 32;
                    }
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap();
        }
        drain.finish().await;
        let uses = storage_uses(&orch, name).await;
        let windows = windows(&uses);
        let mut seqs: Vec<u64> = windows.iter().map(|w| w.seq).collect();
        seqs.sort_unstable();
        assert_eq!(seqs, (1..=windows.len() as u64).collect::<Vec<_>>());
        assert_eq!(windows.iter().map(|w| w.use_count).sum::<u64>(), 200);
        assert_eq!(windows.iter().filter(|w| w.is_final).count(), 1);
    }

    #[tokio::test]
    async fn a_restore_is_one_act_row_written_first() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.restore-act";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let restore = binding.session(
            StorageUsePurpose::Restore,
            invoked().with_operation(cairn_common::authorization::OperationRef::new(
                "restore", "r-1",
            )),
        );
        restore
            .sign_request(&get_object(&format!("{AUDIENCE}/cairn/0")))
            .await
            .unwrap();
        assert_eq!(storage_uses(&orch, name).await.len(), 1);
        for i in 1..20 {
            restore
                .sign_request(&get_object(&format!("{AUDIENCE}/cairn/{i}")))
                .await
                .unwrap();
        }
        std::mem::forget(restore);
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 1);
        assert_eq!(uses[0].phase(), SlotUsePhase::Act);
        assert_eq!(
            uses[0].record().operation.as_ref().map(ToString::to_string),
            Some("restore:r-1".to_string())
        );
        assert_eq!(uses[0].principal, principal_of(invoker()));
    }

    #[tokio::test]
    async fn the_cause_is_the_row_principal() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.cause";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let machine = cairn_common::identity::PrincipalRef::Machine {
            device_id: "this-installation".into(),
        };
        let pass = binding.session(
            StorageUsePurpose::BackupPass,
            StorageCause::orchestrator("this-installation").with_operation(
                cairn_common::authorization::OperationRef::new("backup_run", "7"),
            ),
        );
        pass.sign_request(&put_object("p", 1)).await.unwrap();
        pass.finish().await;
        let (operator, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        binding
            .session(
                StorageUsePurpose::Check,
                StorageCause::invoked_as(operator.clone(), appearance.clone()),
            )
            .sign_request(&get_object(&format!("{AUDIENCE}/cairn/")))
            .await
            .unwrap();
        let uses = storage_uses(&orch, name).await;
        let principals: Vec<_> = uses.iter().map(|row| row.principal.clone()).collect();
        assert_eq!(
            principals,
            [
                principal_of(machine.clone()),
                principal_of(machine),
                principal_of(operator)
            ]
        );
        let appearances: Vec<_> = uses
            .iter()
            .map(|row| row.record().appearance.clone())
            .collect();
        assert_eq!(appearances, [None, None, Some(appearance)]);
        assert_eq!(
            uses[0].record().operation.as_ref().map(ToString::to_string),
            Some("backup_run:7".to_string())
        );
    }

    #[tokio::test]
    async fn a_revocation_ends_a_scoped_operation_with_one_refusal() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.revoked-mid";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let drain = binding.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("revoke-test"),
        );
        for key in ["a", "b"] {
            drain.sign_request(&put_object(key, 1)).await.unwrap();
        }
        revoke_slot(&orch, name).await;
        let refused = Some(SignerError::Denied(crate::security::broker::slot::refusal(
            name,
        )));
        assert_eq!(drain.sign_request(&put_object("c", 1)).await.err(), refused);
        let uses = storage_uses(&orch, name).await;
        let shape: Vec<_> = uses
            .iter()
            .map(|row| {
                let window = row.record().window.as_ref();
                (
                    row.outcome.clone(),
                    row.phase(),
                    window.map(|w| (w.use_count, w.is_final, w.ended)),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                ("allowed_by_grant".into(), SlotUsePhase::Open, None),
                (
                    "allowed_by_grant".into(),
                    SlotUsePhase::Window,
                    Some((2, true, Some(SlotUseEnded::Refused)))
                ),
                ("forbidden".into(), SlotUsePhase::Act, None),
            ]
        );
        for _ in 0..3 {
            assert_eq!(drain.sign_request(&put_object("d", 1)).await.err(), refused);
        }
        drain.finish().await;
        assert_eq!(storage_uses(&orch, name).await.len(), 3);
    }

    #[tokio::test]
    async fn a_rotation_supersedes_a_scoped_operation() {
        use cairn_storage::signing::{S3RequestSigner, SignerError};
        let orch = installed().await;
        let name = "s3.rotated-mid";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let pass = binding.session(
            StorageUsePurpose::BackupPass,
            StorageCause::orchestrator("rotate-test"),
        );
        for key in ["a", "b"] {
            pass.sign_request(&put_object(key, 1)).await.unwrap();
        }
        rotate(&orch, name, "rotated-secret-key-for-mid-window").await;
        assert_eq!(
            pass.sign_request(&put_object("c", 1)).await.err(),
            Some(SignerError::Denied(crate::security::broker::slot::refusal(
                name
            )))
        );
        let uses = storage_uses(&orch, name).await;
        assert!(uses.iter().all(|row| row.outcome == "allowed_by_grant"));
        let windows = windows(&uses);
        assert_eq!(windows.len(), 1);
        assert_eq!(
            (windows[0].use_count, windows[0].is_final, windows[0].ended),
            (2, true, Some(SlotUseEnded::Superseded))
        );
    }

    #[tokio::test]
    async fn the_archive_signer_reopens_after_a_rotation() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.archive-rotation";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("archive-test"),
        );
        let url = format!("{AUDIENCE}/cairn/blob");
        signer.sign_request(&get_object(&url)).await.unwrap();
        let rotated = "rotated-archive-wJalrXUtnFEMI-key";
        rotate(&orch, name, rotated).await;
        let request = get_object(&url);
        let headers = signer.sign_request(&request).await.unwrap().into_headers();
        assert_eq!(
            headers["authorization"].to_str().unwrap(),
            authorization_with(ACCESS, rotated, None, &request)
        );
        let uses = storage_uses(&orch, name).await;
        let shape: Vec<_> = uses
            .iter()
            .map(|row| {
                (
                    row.phase(),
                    row.record().window.as_ref().and_then(|w| w.ended),
                )
            })
            .collect();
        assert_eq!(
            shape,
            [
                (SlotUsePhase::Open, None),
                (SlotUsePhase::Window, Some(SlotUseEnded::Superseded)),
                (SlotUsePhase::Open, None),
            ]
        );
        assert_ne!(uses[0].grant_id, uses[2].grant_id);
        assert_ne!(uses[0].record().operation_id, uses[2].record().operation_id);
        assert_eq!(uses[0].grant_id, uses[1].grant_id);
    }

    #[tokio::test]
    async fn the_archive_signer_refuses_quietly_until_regranted() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.archive-revoked";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let (clock, read) = clock_at(1_800_000_000_000);
        let signer = ArchiveSigner::with_policy(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("archive-test"),
            WindowPolicy::PRODUCTION,
            read,
        );
        signer.sign_request(&put_object("first", 1)).await.unwrap();
        revoke_slot(&orch, name).await;
        for i in 0..10 {
            if i == 5 {
                advance(&clock, 15 * MINUTE_MS);
            }
            assert!(signer
                .sign_request(&put_object(&format!("r{i}"), 1))
                .await
                .is_err());
        }
        let forbidden =
            |rows: &[UseRow]| rows.iter().filter(|row| row.outcome == "forbidden").count();
        assert_eq!(forbidden(&storage_uses(&orch, name).await), 2);
        supplied(&orch, name, SECRET).await;
        signer.sign_request(&put_object("after", 1)).await.unwrap();
        let uses = storage_uses(&orch, name).await;
        let last = uses.last().unwrap();
        assert_eq!(
            (last.outcome.as_str(), last.phase()),
            ("allowed_by_grant", SlotUsePhase::Open)
        );
        assert_eq!(forbidden(&uses), 2);
    }

    fn forbidden(rows: &[UseRow]) -> usize {
        rows.iter().filter(|row| row.outcome == "forbidden").count()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_burst_of_first_requests_against_a_revoked_slot_journals_one_refusal() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.burst-revoked";
        supplied(&orch, name, SECRET).await;
        revoke_slot(&orch, name).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let drain = binding.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("burst-test"),
        );
        let burst = (0..16).map(|i| {
            let drain = drain.clone();
            cairn_common::task::spawn(async move {
                drain.sign_request(&put_object(&format!("b{i}"), 1)).await
            })
        });
        for request in burst.collect::<Vec<_>>() {
            assert!(request.await.unwrap().is_err());
        }
        drain.finish().await;
        assert_eq!(forbidden(&storage_uses(&orch, name).await), 1);

        let archive_name = "s3.burst-archive";
        supplied(&orch, archive_name, SECRET).await;
        revoke_slot(&orch, archive_name).await;
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, archive_name).await,
            StorageCause::orchestrator("burst-test"),
        );
        let burst = (0..16).map(|i| {
            let signer = signer.clone();
            cairn_common::task::spawn(async move {
                let key = format!("c{i}");
                if i % 2 == 0 {
                    signer.sign_request(&put_object(&key, 1)).await
                } else {
                    signer
                        .sign_request(&get_object(&format!("{AUDIENCE}/cairn/{key}")))
                        .await
                }
            })
        });
        for request in burst.collect::<Vec<_>>() {
            assert!(request.await.unwrap().is_err());
        }
        signer.finish().await;
        assert_eq!(forbidden(&storage_uses(&orch, archive_name).await), 1);
    }

    #[tokio::test]
    async fn both_archive_directions_refused_journal_one_refusal() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.archive-both";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("both-test"),
        );
        let read = get_object(&format!("{AUDIENCE}/cairn/r"));
        signer.sign_request(&read).await.unwrap();
        signer.sign_request(&put_object("w", 1)).await.unwrap();
        revoke_slot(&orch, name).await;
        assert!(signer.sign_request(&read).await.is_err());
        assert!(signer.sign_request(&put_object("w2", 1)).await.is_err());
        let uses = storage_uses(&orch, name).await;
        assert_eq!(forbidden(&uses), 1, "{uses:?}");
        let ended: Vec<_> = windows(&uses).iter().map(|w| w.ended).collect();
        assert_eq!(
            ended,
            [Some(SlotUseEnded::Refused), Some(SlotUseEnded::Refused)]
        );
        supplied(&orch, name, SECRET).await;
        signer.sign_request(&read).await.unwrap();
        let after = storage_uses(&orch, name).await;
        let added: Vec<_> = after[uses.len()..]
            .iter()
            .map(|row| (row.outcome.as_str(), row.phase()))
            .collect();
        assert_eq!(added, [("allowed_by_grant", SlotUsePhase::Open)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn cancelled_requests_never_lose_a_closed_window() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.window-cancel";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let binding = binding_for(&orch, &store, name).await;
        let drain = binding.session_with(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("cancel-test"),
            policy(3),
            crate::security::broker::slot::storage_use::wall_clock(),
        );
        drain.sign_request(&put_object("first", 1)).await.unwrap();
        let mut cancelled = 0;
        for i in 0..150u64 {
            let bound = std::time::Duration::from_micros(i % 7 * 150);
            let request = put_object(&format!("k{i}"), 1);
            if tokio::time::timeout(bound, drain.sign_request(&request))
                .await
                .is_err()
            {
                cancelled += 1;
            }
        }
        drain.finish().await;
        let uses = storage_uses(&orch, name).await;
        let windows = windows(&uses);
        let seqs: Vec<u64> = windows.iter().map(|w| w.seq).collect();
        assert_eq!(seqs, (1..=windows.len() as u64).collect::<Vec<_>>());
        assert_eq!(
            windows.iter().map(|w| w.use_count).sum::<u64>(),
            drain.counted(),
            "{cancelled} requests were cancelled"
        );
        assert_eq!(windows.iter().filter(|w| w.is_final).count(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_request_racing_the_end_is_counted_or_refused() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.release-race";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let drain = binding_for(&orch, &store, name).await.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("race-test"),
        );
        drain.sign_request(&put_object("counted", 1)).await.unwrap();
        let (at_count, release) = drain.hold_count();
        let late = {
            let drain = drain.clone();
            cairn_common::task::spawn(async move {
                drain.sign_request(&put_object("late", 1)).await.map(|_| ())
            })
        };
        at_count.await.unwrap();
        drain.finish().await;
        release.send(()).unwrap();
        assert!(
            late.await.unwrap().is_err(),
            "a request after the end is refused"
        );
        let uses = storage_uses(&orch, name).await;
        let windows = windows(&uses);
        assert_eq!(windows.len(), 1);
        assert_eq!(
            (windows[0].use_count, windows[0].ended),
            (1, Some(SlotUseEnded::Finished))
        );
        assert_eq!(drain.counted(), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cancelled_opening_is_not_journaled_twice() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.opening-cancel";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let restore = binding_for(&orch, &store, name)
            .await
            .session(StorageUsePurpose::Restore, invoked());
        let (at_open, release) = restore.hold_opening();
        let first = {
            let restore = restore.clone();
            cairn_common::task::spawn(async move {
                restore
                    .sign_request(&get_object(&format!("{AUDIENCE}/cairn/0")))
                    .await
                    .map(|_| ())
            })
        };
        at_open.await.unwrap();
        first.abort();
        assert!(first.await.is_err(), "the first request was cancelled");
        release.send(()).unwrap();
        restore
            .sign_request(&get_object(&format!("{AUDIENCE}/cairn/1")))
            .await
            .unwrap();
        restore.finish().await;
        let uses = storage_uses(&orch, name).await;
        assert_eq!(uses.len(), 1, "{uses:?}");
        assert_eq!(uses[0].phase(), SlotUsePhase::Act);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn an_end_during_the_opening_still_closes_the_operation() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.opening-end";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let drain = binding_for(&orch, &store, name).await.session(
            StorageUsePurpose::ArchiveDrain,
            StorageCause::orchestrator("opening-end-test"),
        );
        let (at_open, release) = drain.hold_opening();
        let first = {
            let drain = drain.clone();
            cairn_common::task::spawn(async move {
                drain.sign_request(&put_object("a", 1)).await.map(|_| ())
            })
        };
        at_open.await.unwrap();
        let finishing = {
            let drain = drain.clone();
            cairn_common::task::spawn(async move { drain.finish().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(!finishing.is_finished(), "finish waits for the opening");
        release.send(()).unwrap();
        finishing.await.unwrap();
        let uses = storage_uses(&orch, name).await;
        assert!(first.await.unwrap().is_err());
        let shape: Vec<_> = uses
            .iter()
            .map(|row| {
                let window = row.record().window.as_ref();
                (row.phase(), window.map(|w| (w.use_count, w.ended)))
            })
            .collect();
        assert_eq!(
            shape,
            [
                (SlotUsePhase::Open, None),
                (
                    SlotUsePhase::Window,
                    Some((0, Some(SlotUseEnded::Finished)))
                ),
            ]
        );
    }

    #[tokio::test]
    async fn a_shut_archive_signer_opens_nothing_new() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.archive-shut";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("shutdown-test"),
        );
        signer.sign_request(&put_object("a", 1)).await.unwrap();
        revoke_slot(&orch, name).await;
        assert!(signer.sign_request(&put_object("b", 1)).await.is_err());
        signer.finish().await;
        supplied(&orch, name, SECRET).await;
        let before = storage_uses(&orch, name).await.len();
        assert!(signer.sign_request(&put_object("c", 1)).await.is_err());
        assert!(signer
            .sign_request(&get_object(&format!("{AUDIENCE}/cairn/c")))
            .await
            .is_err());
        assert_eq!(storage_uses(&orch, name).await.len(), before);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn archive_shutdown_admits_nothing_while_it_drains() {
        use cairn_storage::signing::S3RequestSigner;
        let orch = installed().await;
        let name = "s3.archive-shutdown-drain";
        supplied(&orch, name, SECRET).await;
        let store = Watched::over_process_store();
        let signer = ArchiveSigner::new(
            binding_for(&orch, &store, name).await,
            StorageCause::orchestrator("shutdown-drain-test"),
        );
        let (at_open, release) = signer.read_session().hold_opening();
        let read = {
            let signer = signer.clone();
            cairn_common::task::spawn(async move {
                signer
                    .sign_request(&get_object(&format!("{AUDIENCE}/cairn/r")))
                    .await
                    .map(|_| ())
            })
        };
        at_open.await.unwrap();
        let finishing = {
            let signer = signer.clone();
            cairn_common::task::spawn(async move { signer.finish().await })
        };
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        assert!(
            !finishing.is_finished(),
            "shutdown waits on the read opening"
        );
        assert!(signer.sign_request(&put_object("w", 1)).await.is_err());
        release.send(()).unwrap();
        finishing.await.unwrap();
        assert!(read.await.unwrap().is_err());
        let uses = storage_uses(&orch, name).await;
        assert!(
            uses.iter()
                .all(|row| row.record().purpose == StorageUsePurpose::ArchiveRead),
            "{uses:?}"
        );
    }

    #[tokio::test]
    async fn a_backup_pass_signs_under_its_own_run() {
        use cairn_storage::testing::{MockS3, BUCKET, REGION};
        let orch = installed().await;
        let s3 = MockS3::start_with_secret(SECRET).await;
        let origin = s3.endpoint().as_str().trim_end_matches('/').to_string();
        let name = "s3.backup-pass";
        supply_fields_to(
            &orch,
            name,
            &[("accessKeyId", ACCESS), ("secretAccessKey", SECRET)],
            json!({"kind": "storage_backend"}),
            SecretSlotBinding {
                scope: SlotScope::Workspace,
                consumer: SlotConsumerSpec::StorageBackend,
                audience: Some(origin),
            },
        )
        .await;
        let store = Watched::over_process_store();
        let binding = Arc::new(
            crate::security::broker::slot::s3_binding_in(
                crate::security::broker::slot::StoreSource::Fixed(store.clone()),
                orch.db.local.clone(),
                &cairn_config::storage::CredentialSlotRef {
                    slot: name.into(),
                    project: None,
                },
                &cairn_core_base::object_storage::S3Target {
                    endpoint: s3.endpoint().clone(),
                    bucket: BUCKET.into(),
                    region: REGION.into(),
                    path_style: true,
                },
            )
            .await
            .unwrap(),
        );
        let cause = StorageCause::orchestrator("backup-test");
        let tick = binding.session(StorageUsePurpose::BackupPass, cause.clone());
        let s3_backend = cairn_storage::s3::S3Backend::new(
            s3.endpoint().clone(),
            BUCKET.into(),
            REGION.into(),
            true,
            tick.clone(),
            MockS3::small_part_options(),
        )
        .unwrap();
        let mut ctx = crate::backup::JobContext::with_backend(
            &orch,
            Arc::new(s3_backend.clone()),
            &cairn_config::storage::destination_from_json(serde_json::json!({
                "id": "default", "label": "Storage bucket",
                "target": {"kind": "s3", "endpoint": s3.endpoint().as_str(),
                           "region": REGION, "bucket": BUCKET,
                           "credentials": {"slot": "s3.cairn"}},
            }))
            .unwrap(),
            tokio::sync::watch::channel(false).1,
        )
        .await
        .unwrap();
        ctx.signed = Some(crate::backup::SignedContext {
            s3: s3_backend,
            binding,
            session: tick,
            cause,
        });
        let pass = ctx.for_pass(42).expect("a signed context derives its pass");
        assert!(pass.backend.head("probe").await.unwrap().is_none());
        pass.finish().await;
        ctx.finish().await;
        let uses = storage_uses(&orch, name).await;
        let shape: Vec<_> = uses
            .iter()
            .map(|row| {
                (
                    row.phase(),
                    row.record().operation.as_ref().map(ToString::to_string),
                    row.principal.clone(),
                )
            })
            .collect();
        let machine = principal_of(cairn_common::identity::PrincipalRef::Machine {
            device_id: "backup-test".into(),
        });
        let run = Some("backup_run:42".to_string());
        assert_eq!(
            shape,
            [
                (SlotUsePhase::Open, run.clone(), machine.clone()),
                (SlotUsePhase::Window, run, machine),
            ]
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_drain_pass_journals_two_rows_however_many_requests() {
        use crate::startup::SignedArchive;
        use cairn_core_base::archival::remote::RemoteArchive;
        use cairn_core_base::archival::remote_migration::{run_migration_pass, MigrateBudget};
        use cairn_core_base::storage::content_store::{content_hash, ContentStore};
        use cairn_storage::testing::{MockS3, BUCKET, REGION};
        let orch = installed().await;
        let s3 = MockS3::start_with_secret(SECRET).await;
        let origin = s3.endpoint().as_str().trim_end_matches('/').to_string();
        let name = "s3.drain";
        supply_fields_to(
            &orch,
            name,
            &[("accessKeyId", ACCESS), ("secretAccessKey", SECRET)],
            json!({"kind": "storage_backend"}),
            SecretSlotBinding {
                scope: SlotScope::Workspace,
                consumer: SlotConsumerSpec::StorageBackend,
                audience: Some(origin),
            },
        )
        .await;
        let store = Watched::over_process_store();
        let binding = Arc::new(
            crate::security::broker::slot::s3_binding_in(
                crate::security::broker::slot::StoreSource::Fixed(store.clone()),
                orch.db.local.clone(),
                &cairn_config::storage::CredentialSlotRef {
                    slot: name.into(),
                    project: None,
                },
                &cairn_core_base::object_storage::S3Target {
                    endpoint: s3.endpoint().clone(),
                    bucket: BUCKET.into(),
                    region: REGION.into(),
                    path_style: true,
                },
            )
            .await
            .unwrap(),
        );
        let signer = ArchiveSigner::new(binding, StorageCause::orchestrator("drain-test"));
        let backend = cairn_storage::s3::S3Backend::new(
            s3.endpoint().clone(),
            BUCKET.into(),
            REGION.into(),
            true,
            signer.clone(),
            MockS3::small_part_options(),
        )
        .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let base = dir.path().canonicalize().unwrap();
        let root = base.join("archive");
        let legacy = cairn_core_base::storage::FileContentStore::open(&root);
        let large = |seed: u32| -> Vec<u8> {
            (0..6 * 1024 * 1024u32)
                .map(|i| ((i + seed) % 251) as u8)
                .collect()
        };
        let mut objects: Vec<Vec<u8>> = (0..38)
            .map(|i| format!("object {i}").into_bytes())
            .collect();
        objects.extend([large(1), large(2)]);
        for bytes in &objects {
            legacy.put(&content_hash(bytes), bytes).await.unwrap();
        }
        let tiered = cairn_storage::tiered::TieredContentStore::open(
            Arc::new(backend.clone()),
            base.join("blob-cache"),
            1 << 20,
        )
        .await
        .unwrap();
        let archive = RemoteArchive::new(
            tiered,
            Some(cairn_core_base::storage::FileContentStore::open_existing(
                &root,
            )),
            "test".into(),
            Some(Arc::new(SignedArchive { backend, signer })),
        );
        s3.clear_requests();
        let budget = MigrateBudget {
            pass_time: std::time::Duration::from_secs(3600),
            concurrency: 4,
            batch_objects: 8,
            batch_bytes: u64::MAX,
            read_bytes_per_sec: 0,
            pause_between_batches: std::time::Duration::ZERO,
            chunk_bytes: 1024 * 1024,
            batch_time: std::time::Duration::from_secs(3600),
            floor_bytes_per_sec: 1,
        };
        let report = run_migration_pass(&orch.db.local, &archive, budget).await;
        assert_eq!(report.migrated, 40, "{report}");
        assert!(s3
            .requests()
            .iter()
            .any(|(method, path)| method == "POST" && path.contains("uploads")));
        let uses = storage_uses(&orch, name).await;
        let shape: Vec<_> = uses
            .iter()
            .map(|row| (row.record().purpose, row.phase()))
            .collect();
        assert_eq!(
            shape,
            [
                (StorageUsePurpose::ArchiveDrain, SlotUsePhase::Open),
                (StorageUsePurpose::ArchiveDrain, SlotUsePhase::Window),
            ]
        );
        let window = windows(&uses)[0];
        assert_eq!(
            (window.is_final, window.ended),
            (true, Some(SlotUseEnded::Finished))
        );
        assert_eq!(window.use_count, s3.requests().len() as u64);
        assert_eq!(window.object_count, 40);
        assert_eq!(
            uses[0]
                .record()
                .operation
                .as_ref()
                .map(|op| op.kind.clone()),
            Some("archive_drain".to_string())
        );
    }

    const LINEAR_TOKEN: &str = "lin_api_wJalrXUtnFEMIK7MDENGbPxRfiCY";

    fn slot_server(slot: &str, script: &str) -> crate::config::mcp_servers::McpServerConfig {
        serde_json::from_value(json!({
            "command": "sh",
            "args": ["-c", script],
            "env": {"LINEAR_TOKEN": format!("${{slot:{slot}/token}}")}
        }))
        .unwrap()
    }

    fn remote_server(slot: &str, url: &str) -> crate::config::mcp_servers::McpServerConfig {
        serde_json::from_value(json!({
            "type": "http",
            "url": url,
            "headers": {"Authorization": format!("Bearer ${{slot:{slot}/token}}")}
        }))
        .unwrap()
    }

    async fn bind_slot(
        orch: &Orchestrator,
        slot: &str,
        server: &str,
        config: &crate::config::mcp_servers::McpServerConfig,
    ) {
        crate::config::mcp_servers::upsert_workspace_mcp_server(&orch.config_dir, server, config)
            .unwrap();
        let audience = crate::security::broker::slot::mcp_audience(config).unwrap();
        let mut spec = json!({"name": slot, "label": "Linear",
            "fields": [{"name": "token", "label": "API token"}],
            "consumer": {"kind": "mcp_server", "server": server}});
        if let Some(origin) = &audience {
            spec["audience"] = json!(origin.to_string());
        }
        let filing = json!({"kind": "secret_slot", "rationale": "Linear needs its API token",
            "wait": false, "slot": spec, "rotate": true});
        let filed = file(
            orch,
            &callback("run"),
            wait::split_filing(&filing).unwrap().input,
        )
        .await
        .unwrap();
        let request = get(orch, &filed.request.id).await.unwrap().unwrap();
        let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        accepted(
            secret_slot::supply(
                orch,
                secret_slot::Supply {
                    id: request.id.clone(),
                    revision: request.revision,
                    facts_version: request.facts.as_ref().unwrap().version,
                    binding: SecretSlotBinding {
                        scope: SlotScope::Workspace,
                        consumer: SlotConsumerSpec::McpServer {
                            server: server.into(),
                        },
                        audience: audience.map(|origin| origin.to_string()),
                    },
                    source: SlotSource::Typed,
                    source_path: None,
                    security_key: None,
                    values: BTreeMap::from([(
                        "token".to_string(),
                        Zeroizing::new(LINEAR_TOKEN.into()),
                    )]),
                },
                &principal,
                &appearance,
            )
            .await,
        )
        .unwrap();
    }

    fn readiness(
        orch: &Orchestrator,
        server: &str,
        config: &crate::config::mcp_servers::McpServerConfig,
        store: Option<Arc<dyn cairn_secret_store::SecretBackend>>,
    ) -> Result<Vec<String>, crate::config::mcp_servers::NotReady> {
        let store = store.unwrap_or_else(|| crate::security::secret_store::backend().unwrap());
        crate::security::broker::slot::readiness_in(
            Ok(store),
            Some(orch.db.local.clone()),
            server,
            config,
        )
    }

    async fn connect_in(
        store: &dyn cairn_secret_store::SecretBackend,
        orch: &Orchestrator,
        slot: &str,
        server: &str,
        config: &crate::config::mcp_servers::McpServerConfig,
    ) -> Result<String, String> {
        crate::security::broker::slot::resolve_in(
            store,
            &orch.db.local,
            &SlotScope::Workspace,
            slot,
            &["token".to_string()],
            &[],
            crate::security::broker::slot::mcp_consumer(server, config),
            crate::security::broker::slot::mcp_audience(config).unwrap(),
            None,
            "test",
        )
        .await
        .map(|values| values.field("token").unwrap().expose().to_string())
        .map_err(|error| error.to_string())
    }

    async fn connect(
        orch: &Orchestrator,
        slot: &str,
        server: &str,
        config: &crate::config::mcp_servers::McpServerConfig,
    ) -> Result<String, String> {
        let store = crate::security::secret_store::backend().unwrap();
        connect_in(&*store, orch, slot, server, config).await
    }

    fn slot_refused(slot: &str) -> crate::config::mcp_servers::NotReady {
        crate::config::mcp_servers::NotReady::SlotRefused {
            slot: slot.to_string(),
            error: crate::security::broker::slot::refusal(slot),
        }
    }

    #[tokio::test]
    async fn mcp_readiness_says_ready_only_when_the_connect_would_be_admitted() {
        let orch = installed().await;
        let slot = "linear.ready";
        let local = slot_server(slot, "exec ./server.sh --stdio");

        assert_eq!(
            readiness(&orch, "linear", &local, None),
            Ok(vec![format!("slot:{slot}/token")])
        );

        bind_slot(&orch, slot, "linear", &local).await;
        assert_eq!(readiness(&orch, "linear", &local, None), Ok(Vec::new()));
        assert_eq!(
            connect(&orch, slot, "linear", &local).await.unwrap(),
            LINEAR_TOKEN
        );

        let edited = slot_server(slot, "exec ./other.sh");
        for (server, config) in [("linear-two", &local), ("linear", &edited)] {
            assert_eq!(
                readiness(&orch, server, config, None),
                Err(slot_refused(slot))
            );
            assert_eq!(
                connect(&orch, slot, server, config).await.unwrap_err(),
                crate::security::broker::slot::refusal(slot)
            );
        }

        let remote = remote_server(slot, "https://mcp.linear.app/mcp");
        bind_slot(&orch, slot, "linear-remote", &remote).await;
        assert_eq!(
            readiness(&orch, "linear-remote", &remote, None),
            Ok(Vec::new())
        );
        let elsewhere = remote_server(slot, "https://mcp.other.example/mcp");
        assert_eq!(
            readiness(&orch, "linear-remote", &elsewhere, None),
            Err(slot_refused(slot))
        );
        assert!(connect(&orch, slot, "linear-remote", &elsewhere)
            .await
            .is_err());
    }

    #[tokio::test]
    async fn mcp_readiness_follows_a_revocation_and_a_replacement_at_once() {
        let orch = installed().await;
        let slot = "linear.revoked";
        let local = slot_server(slot, "exec ./server.sh --stdio");

        bind_slot(&orch, slot, "linear", &local).await;
        assert_eq!(readiness(&orch, "linear", &local, None), Ok(Vec::new()));
        let grant = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            slot,
        )
        .await
        .unwrap()
        .unwrap()
        .grant_id;
        assert!(
            crate::authorization::revoke_grant(&orch.db.local, &grant, Some("operator"))
                .await
                .unwrap()
        );
        assert_eq!(
            readiness(&orch, "linear", &local, None),
            Err(slot_refused(slot))
        );
        assert!(connect(&orch, slot, "linear", &local).await.is_err());

        bind_slot(&orch, slot, "linear", &local).await;
        assert_eq!(readiness(&orch, "linear", &local, None), Ok(Vec::new()));
        let machine = cairn_common::identity::PrincipalRef::Machine {
            device_id: "test".into(),
        };
        crate::security::broker::slot::store_fields(
            &SlotScope::Workspace,
            slot,
            "Linear",
            None,
            cairn_secret_store::Provenance {
                requester: None,
                supplier: Some(machine.clone()),
                supplier_appearance: None,
                writer: machine,
                supplied_at: 1,
                via: cairn_secret_store::Via::Request,
            },
            &[(
                "token".into(),
                Zeroizing::new("lin_api_crashedEXAMPLE".into()),
            )],
        )
        .unwrap();
        assert_eq!(
            readiness(&orch, "linear", &local, None),
            Err(slot_refused(slot))
        );
        assert_eq!(
            connect(&orch, slot, "linear", &local).await.unwrap_err(),
            crate::security::broker::slot::refusal(slot)
        );
        assert!(secret_slot::filled(&orch, &SlotScope::Workspace, slot)
            .await
            .unwrap()
            .is_none());
    }

    #[tokio::test]
    async fn mcp_readiness_gives_a_locked_stores_reason_alike_and_never_unseals() {
        use std::sync::atomic::Ordering;
        let orch = installed().await;
        let slot = "linear.locked";
        let local = slot_server(slot, "exec ./server.sh --stdio");
        bind_slot(&orch, slot, "linear", &local).await;
        let store = Arc::new(Watched {
            inner: crate::security::secret_store::backend().unwrap(),
            unseals: Default::default(),
            locked: Default::default(),
            pause: Default::default(),
        });
        let dyn_store = || Some(store.clone() as Arc<dyn cairn_secret_store::SecretBackend>);
        assert_eq!(
            readiness(&orch, "linear", &local, dyn_store()),
            Ok(Vec::new())
        );
        assert_eq!(
            readiness(&orch, "linear-two", &local, dyn_store()),
            Err(slot_refused(slot))
        );
        assert_eq!(store.unseals.load(Ordering::SeqCst), 0);

        store.locked.store(true, Ordering::SeqCst);
        let granted = readiness(&orch, "linear", &local, dyn_store()).unwrap_err();
        let ungranted = readiness(&orch, "linear-two", &local, dyn_store()).unwrap_err();
        assert_eq!(granted, ungranted);
        let use_path = connect_in(&*store, &orch, slot, "linear", &local)
            .await
            .unwrap_err();
        assert_eq!(
            granted,
            crate::config::mcp_servers::NotReady::CredentialUnavailable { error: use_path }
        );
        assert_eq!(store.unseals.load(Ordering::SeqCst), 0);
    }

    async fn assert_no_value_stored(orch: &Orchestrator, values: &[&str]) {
        use base64::Engine;
        let mut forms = Vec::new();
        for value in values {
            forms.push(value.to_string());
            forms.push(base64::engine::general_purpose::STANDARD.encode(value));
            forms.push(url::form_urlencoded::byte_serialize(value.as_bytes()).collect());
        }
        for table in [
            "requests",
            "request_requesters",
            "request_facts",
            "request_attempts",
            "request_attempt_members",
            "request_outbox",
            "authorization_events",
            "authority_grants",
            "secret_slots",
        ] {
            let columns: Vec<String> = orch
                .db
                .local
                .query_all(
                    format!("SELECT name FROM pragma_table_info('{table}')"),
                    (),
                    |row| cairn_core_base::storage::RowExt::text(row, 0),
                )
                .await
                .unwrap();
            let joined = columns
                .iter()
                .map(|column| format!("COALESCE(CAST(\"{column}\" AS TEXT),'')"))
                .collect::<Vec<_>>()
                .join("||char(31)||");
            let rows: Vec<String> = orch
                .db
                .local
                .query_all(format!("SELECT {joined} FROM {table}"), (), |row| {
                    cairn_core_base::storage::RowExt::text(row, 0)
                })
                .await
                .unwrap();
            for row in rows {
                for form in &forms {
                    assert!(
                        !row.contains(form.as_str()),
                        "{table} holds a supplied value"
                    );
                }
            }
        }
    }

    fn settings_operator() -> OperatorOrigin {
        let (principal, appearance) = operator();
        InvokeAuthority::new()
            .operator_origin(principal, appearance)
            .unwrap()
    }

    async fn from_settings(
        orch: &Orchestrator,
        bucket: &str,
        origin: &str,
    ) -> Result<secret_slot::storage_settings::SettingsCredential, String> {
        secret_slot::storage_settings::request(orch, &settings_operator(), bucket, origin).await
    }

    async fn requested(
        orch: &Orchestrator,
        bucket: &str,
        origin: &str,
    ) -> (OperatorRequest, String) {
        match from_settings(orch, bucket, origin).await.unwrap() {
            secret_slot::storage_settings::SettingsCredential::Requested { filed, slot_name } => {
                (filed.request, slot_name)
            }
            other => panic!("expected a card, got {other:?}"),
        }
    }

    async fn grants(orch: &Orchestrator) -> i64 {
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM authority_grants", ())
            .await
            .unwrap()
            .unwrap()
    }

    #[tokio::test]
    async fn a_settings_filing_names_the_operator_and_mints_one_grant_for_its_origin() {
        let orch = installed().await;
        let (card, name) = requested(&orch, "cairn", AUDIENCE).await;
        assert_eq!(name, "s3.cairn");
        let [asker] = card.requesters.as_slice() else {
            panic!("one contribution");
        };
        let (principal, _) = operator();
        assert!(matches!(principal, PrincipalRef::Machine { .. }));
        assert_eq!(asker.origin_uri, STORAGE_SETTINGS_ORIGIN);
        assert!(asker.run_id.is_empty());
        assert!(asker.wake_destination.is_empty() && asker.owner_uri.is_empty());
        assert_eq!(asker.principal, principal);
        assert!(is_settings_contribution(asker));
        let card = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(
            card.facts.as_ref().unwrap().document["document"]["bindingFixed"],
            true
        );

        let before = grants(&orch).await;
        let done = supply(&orch, &card, SECRET).await.unwrap();
        assert_eq!(done.state, RequestState::Done);
        assert_eq!(grants(&orch).await, before + 1);
        let row = cairn_db::storage::secret_slots::get_slot(
            &orch.db.local,
            crate::authorization::WORKSPACE_ID,
            &SlotScope::Workspace,
            &name,
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(row.requester_run_id, "");
        assert_eq!(stored(&name).provenance.requester, Some(principal));
        let grant = crate::authorization::get_grant(&orch.db.local, &row.grant_id)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            &grant.scope.place,
            cairn_common::authorization::AuthorityPlace::SecretSlot { name: slot, .. } if *slot == name
        ));
        assert_eq!(
            grant.principal,
            cairn_common::authorization::AuthorityPrincipal::default()
        );
        assert_eq!(
            grant.constraints.constraints,
            vec![
                cairn_common::authorization::AuthorityConstraint::SlotBinding {
                    consumer: SlotConsumer::StorageBackend,
                    audience: Some(HttpOrigin::parse(AUDIENCE).unwrap()),
                    generation: 1,
                }
            ]
        );
        let crate::object_storage::EligibleSlots::Ready(slots) =
            crate::object_storage::eligible_backend_slots(&orch.db.local, Some(AUDIENCE))
                .await
                .unwrap()
        else {
            panic!("the store answers");
        };
        assert!(slots.iter().any(|slot| slot.credential_ref == name));
        assert!(matches!(
            from_settings(&orch, "cairn", AUDIENCE).await.unwrap(),
            secret_slot::storage_settings::SettingsCredential::Filled { slot_name } if slot_name == name
        ));
    }

    #[tokio::test]
    async fn a_settings_card_binds_only_the_origin_it_was_filed_for() {
        let orch = installed().await;
        let (card, name) = requested(&orch, "pinned", AUDIENCE).await;
        let before = grants(&orch).await;
        for binding in [
            SecretSlotBinding {
                audience: Some("http://other.lan:9000".into()),
                ..binding()
            },
            SecretSlotBinding {
                audience: None,
                ..binding()
            },
            SecretSlotBinding {
                consumer: SlotConsumerSpec::McpServer {
                    server: "linear".into(),
                },
                ..binding()
            },
            SecretSlotBinding {
                scope: SlotScope::Project {
                    project_id: "project".into(),
                },
                ..binding()
            },
        ] {
            let refused = supply_bound(&orch, &card, SECRET, binding.clone())
                .await
                .unwrap_err();
            assert!(refused.contains("bound to"), "{binding:?}: {refused}");
        }
        assert_eq!(grants(&orch).await, before);
        assert!(
            crate::security::broker::slot::stored(&SlotScope::Workspace, &name)
                .unwrap()
                .is_none()
        );
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().state,
            RequestState::Open
        );
    }

    #[tokio::test]
    async fn a_settings_name_advances_past_a_taken_slot_and_reopens_its_own() {
        let orch = installed().await;
        let agent = file_slot(&orch, "s3.cairn", false).await;
        let (first, name) = requested(&orch, "cairn", AUDIENCE).await;
        assert_eq!(name, "s3.cairn-2");
        let (again, same) = requested(&orch, "cairn", AUDIENCE).await;
        assert_eq!(
            (again.id.as_str(), same.as_str()),
            (first.id.as_str(), "s3.cairn-2")
        );
        assert_eq!(again.requesters.len(), 1);
        let (_, elsewhere) = requested(&orch, "cairn", "http://other.lan:9000").await;
        assert_eq!(elsewhere, "s3.cairn-3");

        supply(&orch, &agent.request, SECRET).await.unwrap();
        assert!(matches!(
            from_settings(&orch, "cairn", AUDIENCE).await.unwrap(),
            secret_slot::storage_settings::SettingsCredential::Filled { slot_name } if slot_name == "s3.cairn"
        ));
        let (_, third) = requested(&orch, "cairn", "http://third.lan:9000").await;
        assert_eq!(third, "s3.cairn-4");

        for suffix in 1..=20 {
            let name = if suffix == 1 {
                "s3.capped".to_string()
            } else {
                format!("s3.capped-{suffix}")
            };
            file_slot(&orch, &name, false).await;
        }
        let refused = from_settings(&orch, "capped", AUDIENCE).await.unwrap_err();
        assert_eq!(refused, "No free credential name for capped");
    }

    #[tokio::test]
    async fn a_destination_draft_refuses_a_slot_bound_to_another_origin() {
        let orch = installed().await;
        let name = "s3.bound";
        let slot = file_slot(&orch, name, false).await;
        supply(&orch, &slot.request, SECRET).await.unwrap();
        let saved = cairn_config::storage::load_saved_storage(&orch.config_dir);
        let mut destination = cairn_config::storage::backup_wire_value(
            &cairn_config::storage::BackupSettings::default(),
        );
        destination["id"] = json!("offsite");
        destination["label"] = json!("Offsite");
        destination["target"] = json!({
            "kind": "s3", "endpoint": "http://other.lan:9000", "bucket": "cairn",
            "region": "us-east-1", "pathStyle": true, "credentials": { "slot": name }
        });
        let refused = super::settings_change::propose(
            &orch,
            &callback("run"),
            cairn_uri::SettingsSection::Storage,
            &json!({
                "value": { "destination": destination },
                "fromDigest": saved.digest(),
                "wait": false
            }),
            false,
        )
        .await
        .unwrap_err();
        assert!(
            refused.contains("cannot use secret slot s3.bound"),
            "{refused}"
        );
        assert_eq!(
            cairn_config::storage::load_saved_storage(&orch.config_dir).digest(),
            saved.digest()
        );
    }

    #[tokio::test]
    async fn the_settings_source_files_only_a_storage_backend_slot() {
        let orch = installed().await;
        let agent = file_slot(&orch, "s3.bound", false).await;
        supply(&orch, &agent.request, SECRET).await.unwrap();
        let filing = |name: &str, audience: &str, extra: serde_json::Value| {
            let mut target = json!({"slot": {
                "name": name, "label": name, "scope": "workspace",
                "fields": [{"name": "accessKeyId", "label": "Access key ID"}],
                "consumer": {"kind": "storage_backend"}, "audience": audience,
            }});
            for (key, value) in extra.as_object().unwrap() {
                target[key] = value.clone();
            }
            FileOperatorRequest {
                kind: RequestKind::SecretSlot,
                target: Some(target),
                act: None,
                draft: None,
                rationale: STORAGE_SETTINGS_RATIONALE.into(),
                waiting: vec![],
                requirements: Default::default(),
            }
        };
        let operator = settings_operator();
        let refused = file_from_storage_settings(
            &orch,
            &operator,
            filing("s3.bound", "http://other.lan:9000", json!({})),
        )
        .await
        .unwrap_err();
        assert_eq!(
            refused,
            "A slot named s3.bound already exists for another origin"
        );
        let mut mcp = filing("s3.mcp", AUDIENCE, json!({}));
        mcp.target.as_mut().unwrap()["slot"]["consumer"] =
            json!({"kind": "mcp_server", "server": "linear"});
        let mut rebuild = filing("s3.rebuild", AUDIENCE, json!({}));
        rebuild.kind = RequestKind::Rebuild;
        for refused in [
            filing("s3.rotated", AUDIENCE, json!({"rotate": true})),
            filing(
                "s3.imported",
                AUDIENCE,
                json!({"suggestedImport": {"path": "/tmp/s3.env"}}),
            ),
            mcp,
            rebuild,
        ] {
            assert!(file_from_storage_settings(&orch, &operator, refused)
                .await
                .unwrap_err()
                .contains("nothing was filed"),);
        }
        assert_eq!(
            list(&orch, RequestFilter::default(), None)
                .await
                .unwrap()
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn no_runless_caller_withdraws_a_settings_card() {
        let orch = installed().await;
        let (card, _) = requested(&orch, "runless", AUDIENCE).await;
        for caller in [
            CallbackRequest::default(),
            CallbackRequest {
                run_id: Some(String::new()),
                ..Default::default()
            },
        ] {
            let input = WithdrawalInput::parse(&json!({"withdraw": true})).unwrap();
            assert!(withdraw_with(&orch, &caller, &card.id, input)
                .await
                .is_err());
            assert!(withdraw(&orch, &caller, &card.id).await.is_err());
        }
        let unchanged = get(&orch, &card.id).await.unwrap().unwrap();
        assert_eq!(unchanged.state, RequestState::Open);
        assert_eq!(unchanged.revision, card.revision);
        assert!(unchanged.requesters.iter().all(|c| c.active));
    }
}

mod outcome_delivery {
    use super::*;

    async fn notices(orch: &Orchestrator) -> Vec<(String, String, String)> {
        orch.db
            .local
            .query_all(
                "SELECT r.recipient_job_id, m.urgency, m.content FROM messages m
                 JOIN message_recipients r ON r.message_id = m.id
                 WHERE m.id LIKE 'reconcile:operator-request:%' ORDER BY m.created_at, m.id"
                    .to_string(),
                (),
                |row| Ok((row.text(0)?, row.text(1)?, row.text(2)?)),
            )
            .await
            .unwrap()
    }

    async fn told(orch: &Orchestrator) -> Vec<(String, String)> {
        orch.db
            .local
            .query_all(
                "SELECT kind, destination FROM request_outbox
                 WHERE kind = 'wake' OR json_extract(payload_json, '$.phase') = 'settled'
                 ORDER BY created_at, id"
                    .to_string(),
                (),
                |row| Ok((row.text(0)?, row.text(1)?)),
            )
            .await
            .unwrap()
    }

    const THREAD: &str = "cairn://p/project/devops";

    fn ask(rationale: &str) -> FileOperatorRequest {
        input(RequestKind::Rebuild, None, rationale)
    }

    async fn accept_then_report(
        orch: &Orchestrator,
        consumer: &TestConsumer,
        id: &str,
        before_report: impl std::future::Future<Output = ()>,
    ) -> Vec<(String, String)> {
        let card = get(orch, id).await.unwrap().unwrap();
        let accepted = accept_card(orch, &card).await.unwrap();
        dispatch_accepted(orch, &accepted.attempts[0].authorization_event_id)
            .await
            .unwrap();
        delivery::drain_once(orch).await.ok();
        let at_acceptance = told(orch).await;
        before_report.await;
        consumer
            .context()
            .report(
                orch,
                "outcome",
                report(RequestAttemptOutcome::Done, true, true),
            )
            .await
            .unwrap();
        delivery::drain_once(orch).await.ok();
        at_acceptance
    }

    #[tokio::test]
    async fn a_builder_that_does_not_wait_is_woken_once_with_the_outcome_and_its_thread_is_told() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file(&orch, &callback("run"), ask("ship it")).await.unwrap();
        assert_eq!(filed.wake_destination, builder);
        let (reply, _) = wait::filed_reply(&filed, &[]);
        assert!(
            reply.contains(&format!("Its outcome wakes {builder} when it settles")),
            "{reply}"
        );

        let at_acceptance = accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert!(
            at_acceptance.is_empty(),
            "acceptance tells nobody: {at_acceptance:?}"
        );

        let mut settled = told(&orch).await;
        settled.sort();
        assert_eq!(
            settled,
            [
                ("reference".to_string(), THREAD.to_string()),
                ("wake".to_string(), builder.clone())
            ]
        );
        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 2, "{sent:?}");
        let (job, urgency, content) = &sent.iter().find(|n| n.0 == "job").unwrap();
        assert_eq!((job.as_str(), urgency.as_str()), ("job", "steer"));
        assert!(
            content.contains(&format!("Operator request {} is done", filed.request.uri)),
            "{content}"
        );
        let (_, urgency, line) = &sent.iter().find(|n| n.0 == "thread-job").unwrap();
        assert_eq!(urgency, "passive", "the thread is told without a turn");
        assert!(
            line.contains(&filed.request.uri) && line.contains(&builder),
            "{line}"
        );
        assert!(line.contains(": done"), "{line}");
    }

    #[tokio::test]
    async fn a_builder_whose_call_holds_the_outcome_gets_no_wake_and_its_thread_is_told() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        assert!(filed.request.requesters[0].answered_by_call);

        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert_eq!(
            told(&orch).await,
            [("reference".to_string(), THREAD.to_string())],
            "no wake row is written for a filer its call answers"
        );
        let resumed =
            wait::trigger(&orch, &filed.request.id, Some(&filed.contribution_id), &[]).await;
        assert!(resumed.contains("is done"), "{resumed}");
        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            (sent[0].0.as_str(), sent[0].1.as_str()),
            ("thread-job", "passive")
        );
    }

    #[tokio::test]
    async fn a_thread_that_files_its_own_request_is_woken_once_at_settlement() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let filed = file(&orch, &callback("thread-run"), ask("mine"))
            .await
            .unwrap();
        assert_eq!(filed.wake_destination, THREAD);

        let at_acceptance = accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert!(at_acceptance.is_empty(), "{at_acceptance:?}");
        assert_eq!(
            told(&orch).await,
            [("wake".to_string(), THREAD.to_string())]
        );
        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 1, "{sent:?}");
        assert_eq!(
            (sent[0].0.as_str(), sent[0].1.as_str()),
            ("thread-job", "steer")
        );
        assert!(sent[0].2.contains("is done"), "{}", sent[0].2);
    }

    #[tokio::test]
    async fn a_gone_filers_outcome_wakes_its_thread_and_says_the_filer_is_gone() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file(&orch, &callback("run"), ask("ship it")).await.unwrap();
        accept_then_report(&orch, &consumer, &filed.request.id, async {
            sql(&orch, "UPDATE jobs SET status='complete' WHERE id='job'").await;
        })
        .await;

        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 1, "only the thread is told: {sent:?}");
        let (job, urgency, content) = &sent[0];
        assert_eq!((job.as_str(), urgency.as_str()), ("thread-job", "steer"));
        assert!(
            content.contains(&format!("Its filer {builder} is gone (its node completed)")),
            "{content}"
        );
        assert!(
            content.contains("is done"),
            "the thread gets the outcome: {content}"
        );
    }

    use crate::runs::durable_suspend::{self, AbandonCause, Condition};

    async fn park(orch: &Orchestrator, filed: &FiledOperatorRequest, state: &str) {
        for statement in [
            "INSERT INTO sessions(id,job_id,status,backend_id,created_at,updated_at) VALUES('session','job','open','handle',1,1)",
            "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('turn','session','run','job',1,'running','initial',1,1)",
        ] {
            sql(orch, statement).await;
        }
        let record = durable_suspend::Record {
            id: "request-wait".into(),
            job_id: "job".into(),
            run_id: "run".into(),
            session_id: "session".into(),
            turn_id: "turn".into(),
            tool_use_id: "tool".into(),
            condition: Condition::OperatorRequest {
                request_id: filed.request.id.clone(),
                contribution_id: Some(filed.contribution_id.clone()),
                settled_attempts: vec![],
            },
            deadline: None,
            created: 1,
        };
        assert!(durable_suspend::park_for_test(&orch.db.local, &record)
            .await
            .unwrap());
        if state != "pending" {
            orch.db
                .local
                .execute(
                    "UPDATE agent_waits SET state=?1 WHERE id='request-wait'",
                    (state.to_string(),),
                )
                .await
                .unwrap();
        }
    }

    async fn abandon(orch: &Orchestrator, cause: AbandonCause) -> usize {
        durable_suspend::abandon_job_waits_for_test(orch, &orch.db.local, "job", cause)
            .await
            .unwrap()
    }

    fn sorted(mut told: Vec<(String, String)>) -> Vec<(String, String)> {
        told.sort();
        told
    }

    #[tokio::test]
    async fn an_abandoned_waiting_call_hands_its_outcome_back_to_a_wake() {
        for cause in [AbandonCause::OperatorCompact, AbandonCause::Superseded] {
            let orch = fixture().await;
            let consumer = register(&orch, RequestKind::Rebuild);
            let builder = home(&orch, "run").await;
            let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
                .await
                .unwrap();
            park(&orch, &filed, "pending").await;
            assert_eq!(abandon(&orch, cause).await, 1, "{cause:?}");
            let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
            assert!(!card.requesters[0].answered_by_call, "{cause:?}");

            accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
            assert_eq!(
                sorted(told(&orch).await),
                [
                    ("reference".to_string(), THREAD.to_string()),
                    ("wake".to_string(), builder.clone())
                ],
                "{cause:?}"
            );
            let sent = notices(&orch).await;
            assert_eq!(sent.len(), 2, "{cause:?}: {sent:?}");
            let to_builder = sent.iter().find(|n| n.0 == "job").unwrap();
            assert_eq!(to_builder.1, "steer");
            assert!(to_builder.2.contains("is done"), "{}", to_builder.2);
            let line = sent.iter().find(|n| n.0 == "thread-job").unwrap();
            assert_eq!(line.1, "passive", "{cause:?}");
        }
    }

    #[tokio::test]
    async fn a_not_started_command_tells_a_parked_call_and_another_filer_once() {
        use crate::fleet::OperatorActStanding;
        let orch = fixture().await;
        let _consumer = register(&orch, RequestKind::Rebuild);
        home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        let joined = file(&orch, &callback("thread-run"), ask("ship it"))
            .await
            .unwrap();
        assert_eq!(joined.request.id, filed.request.id);
        let standing = OperatorActStanding::Waiting {
            since_ms: Some(0),
            wait: Some("waiting to be placed since 1970-01-01T00:00:00Z (1200s)".into()),
        };
        let tell = || {
            super::not_started::tell(
                &orch,
                &filed.request.id,
                "not-started-attempt",
                "local",
                &standing,
                0,
            )
        };
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), tell()).await;
        let (state, resolution) = orch
            .db
            .local
            .query_all(
                "SELECT state, resolution_json FROM agent_waits WHERE id='request-wait'"
                    .to_string(),
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .remove(0);
        assert_ne!(state, "pending");
        assert!(
            resolution
                .as_deref()
                .is_some_and(|text| text.contains("[Run request not started]")),
            "{resolution:?}"
        );
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        let parked = card
            .requesters
            .iter()
            .find(|requester| requester.run_id == "run")
            .unwrap();
        assert!(!parked.answered_by_call, "its outcome now wakes its node");

        let told_once = |sent: Vec<(String, String, String)>| {
            sent.into_iter()
                .filter(|notice| notice.2.contains("[Run request not started]"))
                .map(|notice| notice.0)
                .collect::<Vec<_>>()
        };
        assert_eq!(told_once(notices(&orch).await), ["thread-job".to_string()]);
        let _ = tokio::time::timeout(std::time::Duration::from_secs(5), tell()).await;
        assert_eq!(told_once(notices(&orch).await), ["thread-job".to_string()]);
    }

    #[tokio::test]
    async fn not_started_delivery_is_owned_and_never_doubles_an_outcome() {
        use crate::fleet::OperatorActStanding;
        let standing = || OperatorActStanding::Waiting {
            since_ms: Some(0),
            wait: None,
        };
        let row = |orch: Orchestrator| async move {
            orch.db
                .local
                .query_all(
                    "SELECT state, resolution_json FROM agent_waits WHERE id='request-wait'"
                        .to_string(),
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap()
                .remove(0)
        };

        let orch = fixture().await;
        let _consumer = register(&orch, RequestKind::Rebuild);
        home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        let held = durable_suspend::claim_resolver(&orch, "request-wait").unwrap();
        super::not_started::tell(
            &orch,
            &filed.request.id,
            "held-attempt",
            "local",
            &standing(),
            0,
        )
        .await;
        assert_eq!(row(orch.clone()).await.0, "pending");
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        assert!(card.requesters[0].answered_by_call, "nothing handed back");
        drop(held);

        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        drop(super::not_started::spawn_tell(
            orch.clone(),
            filed.request.id.clone(),
            "owned-attempt".into(),
            "local".into(),
            standing(),
            0,
        ));
        let started = std::time::Instant::now();
        while row(orch.clone()).await.0 == "pending" {
            assert!(
                started.elapsed() < std::time::Duration::from_secs(10),
                "never delivered"
            );
            tokio::time::sleep(std::time::Duration::from_millis(20)).await;
        }
        let (_, resolution) = row(orch.clone()).await;
        assert!(resolution.unwrap().contains("[Run request not started]"));

        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        let wakes = told(&orch)
            .await
            .into_iter()
            .filter(|told| told == &("wake".to_string(), builder.clone()))
            .count();
        assert_eq!(wakes, 1);
        let (_, resolution) = row(orch.clone()).await;
        assert!(resolution.unwrap().contains("[Run request not started]"));
    }

    #[tokio::test]
    async fn a_not_started_hand_back_and_its_answer_are_one_write() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        let record =
            durable_suspend::pending_operator_request_waits(&orch.db.local, &filed.request.id)
                .await
                .unwrap()
                .remove(0);
        let notice = "[Run request not started] notice text";
        assert!(
            durable_suspend::resolve_with_hand_back(&orch.db.local, &record, &builder, notice)
                .await
                .unwrap()
        );
        assert!(!durable_suspend::resolve_with_hand_back(
            &orch.db.local,
            &record,
            &builder,
            "other"
        )
        .await
        .unwrap());
        let row = || async {
            orch.db
                .local
                .query_all(
                    "SELECT state, resolution_json FROM agent_waits WHERE id='request-wait'"
                        .to_string(),
                    (),
                    |row| Ok((row.text(0)?, row.opt_text(1)?)),
                )
                .await
                .unwrap()
                .remove(0)
        };
        assert_eq!(row().await.0, "resolving");
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        assert!(
            !card.requesters[0].answered_by_call,
            "handed back in the same write"
        );

        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert_eq!(
            row().await.1.as_deref(),
            Some(notice),
            "the settled outcome does not replace the stored answer"
        );
        let wakes = told(&orch)
            .await
            .into_iter()
            .filter(|told| told == &("wake".to_string(), builder.clone()))
            .count();
        assert_eq!(wakes, 1);
    }

    #[tokio::test]
    async fn a_stopped_waiting_call_hands_its_outcome_back_to_a_wake() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        durable_suspend::cancel_run_waits_for_stop(
            &orch.db.local,
            "run",
            cairn_core_base::handoff::WithdrawalCause::OperatorStop,
        )
        .await
        .unwrap();
        let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
        assert!(!card.requesters[0].answered_by_call);

        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert_eq!(
            sorted(told(&orch).await),
            [
                ("reference".to_string(), THREAD.to_string()),
                ("wake".to_string(), builder)
            ]
        );
        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 2, "{sent:?}");
        let to_builder = sent.iter().find(|n| n.0 == "job").unwrap();
        assert_eq!(to_builder.1, "steer");
        assert!(to_builder.2.contains("is done"), "{}", to_builder.2);
        assert_eq!(
            sent.iter().find(|n| n.0 == "thread-job").unwrap().1,
            "passive"
        );
    }

    #[tokio::test]
    async fn a_call_abandoned_after_its_outcome_landed_is_woken_once_now() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let builder = home(&orch, "run").await;
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        park(&orch, &filed, "pending").await;
        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert_eq!(
            told(&orch).await,
            [("reference".to_string(), THREAD.to_string())]
        );

        assert_eq!(abandon(&orch, AbandonCause::OperatorCompact).await, 1);
        wait::hand_back(
            &orch,
            "run",
            &filed.request.id,
            Some(&filed.contribution_id),
            &[],
        )
        .await
        .unwrap();
        delivery::drain_once(&orch).await.ok();
        assert_eq!(
            sorted(told(&orch).await),
            [
                ("reference".to_string(), THREAD.to_string()),
                ("wake".to_string(), builder)
            ]
        );
        let to_builder: Vec<_> = notices(&orch)
            .await
            .into_iter()
            .filter(|n| n.0 == "job")
            .collect();
        assert_eq!(to_builder.len(), 1, "{to_builder:?}");
        assert!(to_builder[0].2.contains("is done"), "{}", to_builder[0].2);
    }

    #[tokio::test]
    async fn direct_withdrawal_leaves_one_passive_line_for_the_owner() {
        let orch = fixture().await;
        register(&orch, RequestKind::Rebuild);
        let card = file_rebuild(&orch, "run", "no longer needed").await;
        let input = WithdrawalInput::parse(&json!({"withdraw": true})).unwrap();
        withdraw_with(&orch, &callback("run"), &card.id, input)
            .await
            .unwrap();

        delivery::drain_once(&orch).await.unwrap();
        let sent = notices(&orch).await;
        assert_eq!(sent.len(), 1, "{sent:?}");
        let (job, urgency, line) = &sent[0];
        assert_eq!((job.as_str(), urgency.as_str()), ("thread-job", "passive"));
        assert!(
            line.contains(&card.uri) && line.contains("(which withdrew)"),
            "{line}"
        );
    }

    #[tokio::test]
    async fn parent_withdrawal_notice_replays_passively_once_to_the_nonwaiting_filer() {
        use crate::security::{
            registry as secrets, SecretCategory, SecretId, SecretMaterial, REDACTED,
        };
        const SECRET: &str = "withdrawal-test-Dw94Ul18-request-secret";
        let _guard = secrets::registry()
            .register(
                SecretId::new("operator-request-withdrawal-test"),
                SecretCategory::ProviderKey,
                "test-only withdrawal reason",
                SecretMaterial::from_string(SECRET.into()),
            )
            .unwrap();
        let orch = fixture().await;
        register(&orch, RequestKind::Rebuild);
        let card = file_rebuild(&orch, "run", "no longer needed").await;
        file_rebuild(&orch, "thread-run", "keep open").await;
        let payload = WithdrawalInput::parse(&json!({
            "withdraw": true, "origin": "cairn://p/project/1", "reason": format!("superseded {SECRET}"),
        })).unwrap();
        let result = withdraw_with(&orch, &callback("thread-run"), &card.id, payload)
            .await
            .unwrap();
        assert_eq!(result.request.state, RequestState::Open);
        let read_revision = result.request.revision;
        let old_id = &result.contribution_ids[0];
        let old = result
            .request
            .requesters
            .iter()
            .find(|c| &c.id == old_id)
            .unwrap();
        assert_eq!(
            old.withdrawal.as_ref().unwrap().reason.as_deref(),
            Some(format!("superseded {REDACTED}").as_str())
        );
        let retry =
            WithdrawalInput::parse(&json!({"withdraw":true, "origin":"cairn://p/project/1"}))
                .unwrap();
        assert!(
            withdraw_with(&orch, &callback("thread-run"), &card.id, retry)
                .await
                .is_err()
        );
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().revision,
            read_revision
        );

        delivery::drain_once(&orch).await.unwrap();
        sql(&orch, "UPDATE request_outbox SET delivered_at=NULL WHERE json_extract(payload_json, '$.phase')='withdrawn'").await;
        delivery::drain_once(&orch).await.unwrap();
        let notices = notices(&orch).await;
        assert_eq!(notices.len(), 1, "{notices:?}");
        assert_eq!(
            (notices[0].0.as_str(), notices[0].1.as_str()),
            ("job", "passive")
        );
        assert!(
            notices[0].2.contains(THREAD) && notices[0].2.contains("superseded"),
            "{notices:?}"
        );
        assert!(!notices[0].2.contains(SECRET), "{notices:?}");
        assert!(told(&orch).await.is_empty());
        let refiled = file_rebuild(&orch, "run", "no longer needed").await;
        assert_eq!(refiled.id, card.id);
        assert!(refiled
            .requesters
            .iter()
            .any(|c| &c.id == old_id && !c.active && c.withdrawal.is_some()));
        assert!(refiled.requesters.iter().any(|c| &c.id != old_id
            && c.active
            && c.origin_uri == "cairn://p/project/1"
            && c.withdrawal.is_none()));
    }

    #[tokio::test]
    async fn withdrawal_and_exact_handback_deliver_one_passive_notice_in_either_order() {
        for (withdrawal_first, stopped_mid_append) in [(true, false), (false, false), (true, true)]
        {
            let orch = fixture().await;
            register(&orch, RequestKind::Rebuild);
            let filed = file_for(&orch, &callback("run"), ask("first call"), true)
                .await
                .unwrap();
            let same_home = file_for(&orch, &callback("run"), ask("second call"), true)
                .await
                .unwrap();
            let other = file_for(&orch, &callback("thread-run"), ask("keep open"), true)
                .await
                .unwrap();
            assert_eq!(filed.request.id, same_home.request.id);
            assert_eq!(filed.request.id, other.request.id);
            let withdraw = || {
                store::withdraw_selected_request(
                    &orch.db.local,
                    &filed.request.id,
                    store::WithdrawalSelection {
                        origin: filed.origin_uri.clone(),
                        contribution_ids: vec![
                            filed.contribution_id.clone(),
                            same_home.contribution_id.clone(),
                        ],
                        attribution: cairn_common::requests::RequestWithdrawal {
                            withdrawer_uri: THREAD.into(),
                            withdrawer_home: None,
                            reason: Some("obsolete".into()),
                            at: 2,
                        },
                        parent: None,
                        interrupted: None,
                    },
                )
            };
            let handback = || {
                wait::hand_back(
                    &orch,
                    "run",
                    &filed.request.id,
                    Some(&filed.contribution_id),
                    &[],
                )
            };

            if stopped_mid_append {
                park(&orch, &filed, "resolving").await;
                sql(&orch, "UPDATE jobs SET open_cairn_waits=1 WHERE id='job'").await;
                sql(
                    &orch,
                    "UPDATE agent_waits SET result_stored_at=2 WHERE id='request-wait'",
                )
                .await;
                withdraw().await.unwrap();
                durable_suspend::cancel_run_waits_for_stop(
                    &orch.db.local,
                    "run",
                    cairn_core_base::handoff::WithdrawalCause::OperatorStop,
                )
                .await
                .unwrap();
                let before = get(&orch, &filed.request.id).await.unwrap().unwrap();
                assert!(before.requesters.iter().all(|c| c.answered_by_call));
                durable_suspend::reconcile(&orch).await;
                assert!(orch.db.local.query_opt(
                    "SELECT 1 FROM agent_waits WHERE id='request-wait' AND state='cancelled' AND resolved_at IS NOT NULL",
                    (),
                    |_| Ok(()),
                ).await.unwrap().is_some());
            } else if withdrawal_first {
                withdraw().await.unwrap();
                handback().await.unwrap();
            } else {
                handback().await.unwrap();
                withdraw().await.unwrap();
            }
            handback().await.unwrap();
            let card = get(&orch, &filed.request.id).await.unwrap().unwrap();
            assert_eq!(card.state, RequestState::Open);
            for (id, held) in [
                (&filed.contribution_id, false),
                (&same_home.contribution_id, true),
                (&other.contribution_id, true),
            ] {
                assert_eq!(
                    card.requesters
                        .iter()
                        .find(|c| &c.id == id)
                        .unwrap()
                        .answered_by_call,
                    held,
                );
            }
            let notices: Vec<_> = store::pending_outbox(&orch.db.local, 100)
                .await
                .unwrap()
                .into_iter()
                .filter(|row| row.payload["phase"] == "withdrawn")
                .collect();
            assert_eq!(notices.len(), 1);
            assert_eq!(
                notices[0].destination.as_deref(),
                Some(filed.wake_destination.as_str())
            );
            assert_eq!(notices[0].payload["withdrawal"]["reason"], "obsolete");
        }
    }

    #[tokio::test]
    async fn a_call_that_resumed_with_its_outcome_is_not_woken_again() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let filed = file_for(&orch, &callback("run"), ask("ship it"), true)
            .await
            .unwrap();
        accept_then_report(&orch, &consumer, &filed.request.id, async {}).await;
        assert!(
            wait::trigger(&orch, &filed.request.id, Some(&filed.contribution_id), &[])
                .await
                .contains("is done")
        );
        park(&orch, &filed, "resolved").await;
        assert_eq!(abandon(&orch, AbandonCause::OperatorCompact).await, 0);
        delivery::drain_once(&orch).await.ok();
        assert_eq!(
            told(&orch).await,
            [("reference".to_string(), THREAD.to_string())]
        );
        assert!(notices(&orch).await.iter().all(|n| n.0 != "job"));
    }

    #[tokio::test]
    async fn each_home_that_files_the_same_request_is_its_own_filer() {
        let orch = fixture().await;
        let consumer = register(&orch, RequestKind::Rebuild);
        let (first, second) = (home(&orch, "run").await, home(&orch, "child-run").await);
        let waiting = file_for(&orch, &callback("run"), ask("same"), true)
            .await
            .unwrap();
        let woken = file(&orch, &callback("child-run"), ask("same"))
            .await
            .unwrap();
        assert_eq!(woken.request.id, waiting.request.id);
        assert_eq!(woken.wake_destination, second);
        let (reply, _) = wait::filed_reply(&woken, &[]);
        assert!(
            reply.contains(&format!("Its outcome wakes {second} ")),
            "{reply}"
        );
        let card = get(&orch, &woken.request.id).await.unwrap().unwrap();
        let by_home = |home: &str| {
            card.requesters
                .iter()
                .find(|c| c.wake_destination == home)
                .unwrap()
                .answered_by_call
        };
        assert_eq!(card.requesters.len(), 2);
        assert!(by_home(&first) && !by_home(&second));

        accept_then_report(&orch, &consumer, &waiting.request.id, async {}).await;
        assert!(wait::trigger(
            &orch,
            &waiting.request.id,
            Some(&waiting.contribution_id),
            &[]
        )
        .await
        .contains("is done"));
        assert_eq!(
            sorted(told(&orch).await),
            [
                ("reference".to_string(), THREAD.to_string()),
                ("wake".to_string(), second.clone())
            ]
        );
        let sent = notices(&orch).await;
        let line = &sent.iter().find(|n| n.0 == "thread-job").unwrap().2;
        assert!(line.contains(&first) && line.contains(&second), "{line}");
        assert!(line.contains("Its filers have the outcome"), "{line}");
        let mut recipients: Vec<&str> = sent.iter().map(|n| n.0.as_str()).collect();
        recipients.sort();
        assert_eq!(recipients, ["child", "thread-job"]);
    }

    #[tokio::test]
    async fn coalesced_builders_are_each_told_once_and_their_thread_once() {
        let orch = fixture().await;
        for statement in [
            "INSERT INTO issues(id,project_id,number,title,status,parent_thread_id,created_at,updated_at) VALUES('issue-2','project',2,'Other','active','thread',1,1)",
            "INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('execution-2','recipe','issue-2','project','running',1,1)",
            "INSERT INTO jobs(id,execution_id,issue_id,project_id,node_name,status,created_at,updated_at,uri_segment) VALUES('job-2','execution-2','issue-2','project','Builder','running',1,1,'builder')",
            "INSERT INTO runs(id,project_id,issue_id,job_id,status,created_at,updated_at,start_mode) VALUES('run-2','project','issue-2','job-2','live',1,1,'resume')",
        ] {
            sql(&orch, statement).await;
        }
        let consumer = register(&orch, RequestKind::Rebuild);
        let mut id = None;
        for run in ["run", "child-run", "run-2"] {
            let filed = file(&orch, &callback(run), ask(run)).await.unwrap();
            assert_eq!(
                *id.get_or_insert(filed.request.id.clone()),
                filed.request.id
            );
        }
        accept_then_report(&orch, &consumer, &id.unwrap(), async {}).await;

        let mut homes = vec![
            home(&orch, "run").await,
            home(&orch, "child-run").await,
            home(&orch, "run-2").await,
        ];
        homes.sort();
        let told = told(&orch).await;
        let mut woken: Vec<String> = told
            .iter()
            .filter(|(kind, _)| kind == "wake")
            .map(|(_, destination)| destination.clone())
            .collect();
        woken.sort();
        assert_eq!(woken, homes, "each builder once");
        assert_eq!(
            told.iter().filter(|(kind, _)| kind == "reference").count(),
            1,
            "the thread once: {told:?}"
        );
        let sent = notices(&orch).await;
        let mut recipients: Vec<&str> = sent.iter().map(|n| n.0.as_str()).collect();
        recipients.sort();
        assert_eq!(recipients, ["child", "job", "job-2", "thread-job"]);
        let line = &sent.iter().find(|n| n.0 == "thread-job").unwrap().2;
        for builder in &homes {
            assert!(line.contains(builder.as_str()), "{line}");
        }
    }
}

mod security_key_acceptance {
    use super::fenced_command_acceptance::{act, card_document, device_owner, filed_with};
    use super::restart_carry::{machine_back, remeasured, restart};
    use super::*;
    use crate::security::local_verification::MAC_KEY_ACTIVE_REFUSAL;
    use crate::security::security_key_acts::test_mac_key::TestMacKey;
    use crate::security::security_key_acts::{
        IssuedChallenge, PresentedProof, Signer, DESKTOP_OPERATOR_CREDENTIAL_REF,
    };
    use cairn_common::identity::SignedCoverage;
    use cairn_common::requests::materiality::FactField;
    use cairn_common::security_key::{
        ActAssertion, ActChallenge, Assertion, Attachment, Protocol, PublicKey, RP_ID,
    };
    use cairn_db::storage::security_key_ceremonies::{
        self as ceremonies, CeremonyId, CeremonyState,
    };
    use cairn_db::storage::security_keys::{
        self as keys, CredentialMaterial, NewSecurityKey, PendingInsert, SecurityKeyLabel,
        SecurityKeyScope, UnverifiedAttestation,
    };
    use security_key::{
        accept_request_key_verification, prepare_request_key_verification, RequestKeyChallenge,
    };
    use sha2::{Digest, Sha256};

    const CREDENTIAL: [u8; 48] = [0x5a; 48];
    const SECOND_CREDENTIAL: [u8; 48] = [0x6b; 48];

    pub(super) enum Authenticator {
        Es256(p256::ecdsa::SigningKey),
        Ed25519(ed25519_dalek::SigningKey),
    }

    impl Authenticator {
        pub(super) fn both() -> [Self; 2] {
            [
                Self::Es256(p256::ecdsa::SigningKey::from_slice(&[7; 32]).unwrap()),
                Self::Ed25519(ed25519_dalek::SigningKey::from_bytes(&[9; 32])),
            ]
        }

        pub(super) fn credential(&self) -> Vec<u8> {
            match self {
                Self::Es256(_) => CREDENTIAL.to_vec(),
                Self::Ed25519(_) => SECOND_CREDENTIAL.to_vec(),
            }
        }

        fn public(&self) -> PublicKey {
            match self {
                Self::Es256(key) => {
                    let point = key.verifying_key().to_encoded_point(false);
                    PublicKey::Es256 {
                        x: point.x().unwrap().as_slice().try_into().unwrap(),
                        y: point.y().unwrap().as_slice().try_into().unwrap(),
                    }
                }
                Self::Ed25519(key) => PublicKey::Ed25519 {
                    x: key.verifying_key().to_bytes(),
                },
            }
        }

        pub(super) fn tap(&self, challenge: &ActChallenge, counter: u32) -> ActAssertion {
            let mut data = Sha256::digest(RP_ID.as_bytes()).to_vec();
            data.push(0x01);
            data.extend_from_slice(&counter.to_be_bytes());
            let mut message = data.clone();
            message.extend_from_slice(&challenge.client_data_hash);
            let signature = match self {
                Self::Es256(key) => {
                    use p256::ecdsa::signature::Signer;
                    let signature: p256::ecdsa::Signature = key.sign(&message);
                    signature.to_der().as_bytes().to_vec()
                }
                Self::Ed25519(key) => ed25519_dalek::Signer::sign(key, &message)
                    .to_bytes()
                    .to_vec(),
            };
            ActAssertion {
                ceremony_id: challenge.ceremony_id.clone(),
                assertion: Assertion {
                    credential_id: self.credential(),
                    authenticator_data: data,
                    signature,
                    protocol: Protocol::Ctap2,
                    attachment: Attachment::CrossPlatform,
                },
            }
        }
    }

    pub(super) fn scope(orch: &Orchestrator) -> SecurityKeyScope {
        SecurityKeyScope::new(
            orch.anon_device_manager.device_id(),
            DESKTOP_OPERATOR_CREDENTIAL_REF,
        )
        .unwrap()
    }

    pub(super) fn desktop() -> (PrincipalRef, AppearanceSnapshot) {
        let principal = PrincipalRef::Machine {
            device_id: "test-device".into(),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::DesktopCredential,
            VerificationStatus::Verified,
            None,
            None,
            None,
            Some(CredentialRef::new(DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()),
            VerificationStrength::new("desktop_credential").unwrap(),
            1,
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
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        (principal, appearance)
    }

    pub(super) async fn enroll(orch: &Orchestrator, authenticator: &Authenticator) {
        let public = authenticator.public();
        let key = NewSecurityKey {
            scope: scope(orch),
            label: SecurityKeyLabel::new("Desk key").unwrap(),
            material: CredentialMaterial::new(
                authenticator.credential(),
                &public.to_cose(),
                public.algorithm(),
            )
            .unwrap(),
            registration_counter: 0,
            attestation: UnverifiedAttestation::new("packed", [1; 16], None).unwrap(),
            created_at_ms: 1,
        };
        let PendingInsert::Inserted(id) = keys::insert_pending(&orch.db.local, &key).await.unwrap()
        else {
            panic!("key not inserted");
        };
        let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        let scope = scope(orch);
        orch.db
            .local
            .write(move |conn| {
                let (scope, id, principal, appearance) = (
                    scope.clone(),
                    id.clone(),
                    principal.clone(),
                    appearance.clone(),
                );
                Box::pin(async move {
                    keys::activate_conn(conn, &scope, &id, 0, &principal, &appearance, 2).await
                })
            })
            .await
            .unwrap();
    }

    async fn filed_card(orch: &Orchestrator) -> (OperatorRequest, Arc<TestConsumer>) {
        let (card, consumer) = filed_with(orch, act()).await;
        consumer.facts.lock().unwrap().document = card_document("holds");
        refresh_facts(orch, &card.id).await.unwrap();
        (get(orch, &card.id).await.unwrap().unwrap(), consumer)
    }

    pub(super) fn fido(issued: IssuedChallenge) -> ActChallenge {
        match issued {
            IssuedChallenge::SecurityKey(challenge) => challenge,
            IssuedChallenge::MacKey(_) => panic!("a security-key prepare issued a Mac challenge"),
        }
    }

    async fn prepare_with(
        orch: &Orchestrator,
        card: &OperatorRequest,
        signer: Signer,
    ) -> Result<IssuedChallenge, String> {
        let (principal, template) = desktop();
        match prepare_request_key_verification(
            orch,
            &card.id,
            card.revision,
            card.facts.as_ref().unwrap().version,
            &principal,
            &template,
            signer,
        )
        .await?
        {
            RequestKeyChallenge::Issued(challenge) => Ok(challenge),
            RequestKeyChallenge::Changed(outcome) => Err(format!("changed: {outcome:?}")),
        }
    }

    async fn prepare(orch: &Orchestrator, card: &OperatorRequest) -> Result<ActChallenge, String> {
        prepare_with(orch, card, Signer::SecurityKey)
            .await
            .map(fido)
    }

    async fn submit_proof(
        orch: &Orchestrator,
        card: &OperatorRequest,
        presented: &PresentedProof,
    ) -> Result<AcceptOutcome, String> {
        let (principal, template) = desktop();
        accept_request_key_verification(
            orch,
            &card.id,
            card.revision,
            card.facts.as_ref().unwrap().version,
            &principal,
            &template,
            presented,
        )
        .await
    }

    async fn submit(
        orch: &Orchestrator,
        card: &OperatorRequest,
        presented: &ActAssertion,
    ) -> Result<AcceptOutcome, String> {
        submit_proof(orch, card, &PresentedProof::SecurityKey(presented.clone())).await
    }

    #[tokio::test]
    async fn a_timestamp_accepts_nothing_while_this_macs_key_is_active() {
        let orch = fixture().await;
        let (card, _consumer) = filed_card(&orch).await;
        let now = chrono::Utc::now().timestamp_millis();
        let (principal, owner) = device_owner(now);
        let key = TestMacKey::new(2)
            .enroll(&orch.db.local, &scope(&orch), &owner)
            .await;
        let version = card.facts.as_ref().unwrap().version;
        let refused = accept(&orch, &card.id, card.revision, version, &principal, &owner).await;
        assert_eq!(refused.unwrap_err(), MAC_KEY_ACTIVE_REFUSAL);
        assert!(proof_attempts(&orch).await.is_empty());
        TestMacKey::revoke(&orch.db.local, &scope(&orch), &key).await;
        let (principal, owner) = device_owner(chrono::Utc::now().timestamp_millis());
        let accepted =
            accepted(accept(&orch, &card.id, card.revision, version, &principal, &owner).await)
                .unwrap();
        assert_eq!(accepted.state, RequestState::Accepted);
    }

    #[tokio::test]
    async fn this_macs_key_accepts_its_card_once() {
        let orch = fixture().await;
        let (card, _consumer) = filed_card(&orch).await;
        let (_, owner) = device_owner(chrono::Utc::now().timestamp_millis());
        let mac = TestMacKey::new(4);
        mac.enroll(&orch.db.local, &scope(&orch), &owner).await;
        let IssuedChallenge::MacKey(challenge) =
            prepare_with(&orch, &card, Signer::MacKey).await.unwrap()
        else {
            panic!("a Mac key prepare issues a Mac key challenge");
        };
        let presented = PresentedProof::MacKey(mac.answer(&challenge));
        let accepted = accepted(submit_proof(&orch, &card, &presented).await).unwrap();
        assert_eq!(accepted.state, RequestState::Accepted);
        let attempts = proof_attempts(&orch).await;
        assert_eq!(attempts.len(), 1);
        let attempt = store::get_attempt(&orch.db.local, &attempts[0])
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            attempt
                .acceptance
                .appearance
                .evidence()
                .verification
                .method(),
            VerificationMethod::MacSecureEnclaveUserPresence
        );
        assert!(submit_proof(&orch, &card, &presented).await.is_err());
        assert_eq!(proof_attempts(&orch).await.len(), 1);
    }

    async fn ceremony(orch: &Orchestrator, challenge: &ActChallenge) -> CeremonyState {
        let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
        ceremonies::get(&orch.db.local, &scope(orch), &id)
            .await
            .unwrap()
            .unwrap()
            .state
    }

    pub(super) async fn proof_attempts(orch: &Orchestrator) -> Vec<String> {
        orch.db
            .local
            .query_all("SELECT attempt_id FROM security_key_proofs", (), |row| {
                row.text(0)
            })
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn a_real_tap_accepts_its_card_once_and_carries_a_witness_and_scratch_move() {
        for authenticator in Authenticator::both() {
            let orch = fixture().await;
            let (card, consumer) = filed_card(&orch).await;
            enroll(&orch, &authenticator).await;
            let challenge = prepare(&orch, &card).await.unwrap();
            assert_eq!(
                challenge.allow_credentials,
                vec![authenticator.credential()]
            );

            {
                let mut facts = consumer.facts.lock().unwrap();
                let current = facts.fenced_command.as_mut().unwrap();
                current.witness.connection_generation = 5;
                current.scratch_head = Some("h2".into());
            }
            let presented = authenticator.tap(&challenge, 7);
            let accepted = accepted(submit(&orch, &card, &presented).await).unwrap();
            assert_eq!(accepted.state, RequestState::Accepted);
            assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Consumed);

            let attempts = proof_attempts(&orch).await;
            assert_eq!(attempts.len(), 1);
            let attempt = store::get_attempt(&orch.db.local, &attempts[0])
                .await
                .unwrap()
                .unwrap();
            let acceptance = &attempt.acceptance;
            let record = &acceptance.appearance.evidence().verification;
            assert_eq!(
                record.method(),
                VerificationMethod::Fido2SecurityKeyUserPresence
            );
            assert_eq!(record.session(), Some(challenge.ceremony_id.as_str()));
            let signed = record.signed().unwrap();
            assert_eq!(
                *signed.coverage(),
                SignedCoverage::MaterialProjection { version: 1 }
            );
            assert_eq!(
                signed.digest_sha256(),
                hex::encode(challenge.client_data_hash)
            );
            let fenced = acceptance.fenced_command.as_ref().unwrap();
            assert_eq!(fenced.witness.connection_generation, 5);
            assert!(acceptance.binding.names(&registry::act_digest(
                acceptance.kind,
                acceptance.target.as_deref(),
                Some(fenced),
                None,
                None,
            )));
            assert_eq!(fenced.scratch_head.as_deref(), Some("h2"));
            for field in [FactField::ConnectionGeneration, FactField::ScratchHead] {
                assert!(
                    acceptance
                        .rebound
                        .iter()
                        .any(|change| change.field == field),
                    "{field:?}: {:?}",
                    acceptance.rebound
                );
            }

            assert!(submit(&orch, &card, &presented).await.is_err());
            assert_eq!(proof_attempts(&orch).await.len(), 1);
        }
    }

    #[tokio::test]
    async fn only_the_issued_challenge_for_the_card_as_shown_accepts() {
        let orch = fixture().await;
        let (card, consumer) = filed_card(&orch).await;
        assert!(prepare(&orch, &card).await.is_err());
        let [authenticator, _] = Authenticator::both();
        enroll(&orch, &authenticator).await;

        let challenge = prepare(&orch, &card).await.unwrap();
        let mut forged = challenge.clone();
        forged.client_data_hash = Sha256::digest(b"").into();
        assert!(submit(&orch, &card, &authenticator.tap(&forged, 1))
            .await
            .is_err());
        assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Failed);

        let challenge = prepare(&orch, &card).await.unwrap();
        *consumer.facts_error.lock().unwrap() = Some("studio is offline".into());
        let outcome = submit(&orch, &card, &authenticator.tap(&challenge, 2))
            .await
            .unwrap();
        assert!(
            matches!(outcome, AcceptOutcome::Changed { .. }),
            "{outcome:?}"
        );
        assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Changed);
        assert!(proof_attempts(&orch).await.is_empty());
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().state,
            RequestState::Open
        );
    }

    #[tokio::test]
    async fn a_moved_floor_or_sandbox_is_asked_again_under_a_fresh_ceremony() {
        let [authenticator, _] = Authenticator::both();
        let mut unconfined = card_document("holds");
        unconfined["sandbox"] = json!("unconfined");
        for (field, moved) in [
            (
                FactField::CredentialFloor,
                card_document("cannot be applied"),
            ),
            (FactField::SandboxMode, unconfined),
        ] {
            let orch = fixture().await;
            let (card, consumer) = filed_card(&orch).await;
            enroll(&orch, &authenticator).await;
            let challenge = prepare(&orch, &card).await.unwrap();
            consumer.facts.lock().unwrap().document = moved;
            let (request, changes) =
                match submit(&orch, &card, &authenticator.tap(&challenge, 1)).await {
                    Ok(AcceptOutcome::Changed {
                        request, changes, ..
                    }) => (request, changes),
                    other => panic!("{field:?} must be read again: {other:?}"),
                };
            assert!(changes.iter().any(|c| c.field == field), "{changes:?}");
            assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Changed);
            assert!(proof_attempts(&orch).await.is_empty());
            assert!(request.facts.as_ref().unwrap().version > card.facts.as_ref().unwrap().version);

            assert!(submit(&orch, &request, &authenticator.tap(&challenge, 2))
                .await
                .is_err());
            let fresh = prepare(&orch, &request).await.unwrap();
            assert_ne!(fresh.ceremony_id, challenge.ceremony_id);
            assert_ne!(fresh.client_data_hash, challenge.client_data_hash);
            let accepted =
                accepted(submit(&orch, &request, &authenticator.tap(&fresh, 3)).await).unwrap();
            assert_eq!(accepted.state, RequestState::Accepted);
            assert_eq!(proof_attempts(&orch).await.len(), 1);
        }
    }

    async fn revoke(orch: &Orchestrator, authenticator: &Authenticator) {
        let scope = scope(orch);
        let id = keys::protected_by_credential(&orch.db.local, &scope, &authenticator.credential())
            .await
            .unwrap()
            .unwrap()
            .id;
        let (principal, appearance) = device_owner(chrono::Utc::now().timestamp_millis());
        let revoked = orch
            .db
            .local
            .write(move |conn| {
                let (scope, id, principal, appearance) = (
                    scope.clone(),
                    id.clone(),
                    principal.clone(),
                    appearance.clone(),
                );
                Box::pin(async move {
                    keys::revoke_conn(conn, &scope, &id, &principal, &appearance, 3).await
                })
            })
            .await
            .unwrap();
        assert!(matches!(revoked, keys::Revocation::Revoked(_)));
    }

    async fn high_water(orch: &Orchestrator) -> u32 {
        keys::active_keys(&orch.db.local, &scope(orch))
            .await
            .unwrap()[0]
            .sign_count
    }

    #[tokio::test]
    async fn a_revoked_key_accepts_nothing_and_another_key_still_does() {
        let [kept, revoked] = Authenticator::both();
        let orch = fixture().await;
        let (card, _consumer) = filed_card(&orch).await;
        enroll(&orch, &kept).await;
        enroll(&orch, &revoked).await;
        let challenge = prepare(&orch, &card).await.unwrap();
        let mut offered = challenge.allow_credentials.clone();
        offered.sort();
        let mut enrolled = vec![kept.credential(), revoked.credential()];
        enrolled.sort();
        assert_eq!(offered, enrolled);

        revoke(&orch, &revoked).await;
        assert!(submit(&orch, &card, &revoked.tap(&challenge, 1))
            .await
            .is_err());
        assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Failed);
        assert!(proof_attempts(&orch).await.is_empty());
        assert_eq!(
            get(&orch, &card.id).await.unwrap().unwrap().state,
            RequestState::Open
        );

        let challenge = prepare(&orch, &card).await.unwrap();
        assert_eq!(challenge.allow_credentials, vec![kept.credential()]);
        let accepted = accepted(submit(&orch, &card, &kept.tap(&challenge, 1)).await).unwrap();
        assert_eq!(accepted.state, RequestState::Accepted);
        assert_eq!(proof_attempts(&orch).await.len(), 1);
    }

    fn rebuild_document(observed_at: i64) -> serde_json::Value {
        json!({"observedAt": observed_at, "candidate": {"branch": "main", "commit": commit('b')}, "checks": []})
    }

    fn drain_document(revision: u64) -> serde_json::Value {
        json!({
            "executor": {
                "uri": "cairn://executors/machine",
                "id": "machine",
                "drainKey": cairn_config::fleet::FleetConfig::drain_key("machine").to_string(),
            },
            "machineRevision": revision,
            "owners": [{"owner": "operator", "reason": "r", "generation": 7, "provenance": null}],
        })
    }

    async fn printed_card(
        orch: &Orchestrator,
        kind: RequestKind,
    ) -> (OperatorRequest, Arc<TestConsumer>) {
        match kind {
            RequestKind::FencedCommand => filed_card(orch).await,
            RequestKind::Rebuild => {
                let consumer = register(orch, kind);
                consumer.facts.lock().unwrap().document = rebuild_document(1);
                (file_rebuild(orch, "run", "ship it").await, consumer)
            }
            RequestKind::LiftDrain => {
                let consumer = register(orch, kind);
                consumer.facts.lock().unwrap().document = drain_document(9);
                (file_machine_lift(orch).await, consumer)
            }
            RequestKind::SecretSlot => unreachable!("a slot is supplied, never accepted"),
            RequestKind::UpstreamContribution => {
                unreachable!("not a phone-signed card; its consumer's tests cover its acceptance")
            }
            RequestKind::CreateThread => {
                unreachable!("a requested thread is filed by its collection append")
            }
            RequestKind::SettingsChange => unreachable!("not a phone-signed card"),
            RequestKind::CreateBucket => {
                unreachable!("a requested bucket is filed by the bucket service")
            }
            RequestKind::SearchUpgrade => {
                unreachable!("a search upgrade is filed by Cairn; its consumer's tests cover it")
            }
            RequestKind::Grant => {
                unreachable!("a grant's own consumer tests cover its acceptance")
            }
        }
    }

    #[tokio::test]
    async fn a_restart_asks_a_key_tapped_acceptance_again_in_every_kind() {
        let [authenticator, _] = Authenticator::both();
        for kind in [
            RequestKind::FencedCommand,
            RequestKind::Rebuild,
            RequestKind::LiftDrain,
        ] {
            let orch = fixture().await;
            let (card, _) = printed_card(&orch, kind).await;
            enroll(&orch, &authenticator).await;
            let challenge = prepare(&orch, &card).await.unwrap();
            let presented = authenticator.tap(&challenge, 7);
            let accepted = accepted(submit(&orch, &card, &presented).await).unwrap();
            let parent = accepted.attempts[0].clone();

            let (orch, consumer) = restart(orch, kind).await;
            let _executor = match kind {
                RequestKind::FencedCommand => {
                    remeasured(&consumer, None);
                    consumer.facts.lock().unwrap().document = card_document("holds");
                    Some(machine_back(&orch))
                }
                RequestKind::Rebuild => {
                    consumer.facts.lock().unwrap().document = rebuild_document(2);
                    None
                }
                _ => {
                    let mut facts = consumer.facts.lock().unwrap();
                    facts.document = drain_document(10);
                    facts.drain.as_mut().unwrap().machine_revision = 10;
                    None
                }
            };
            let outcome = carry::evaluate_gated(&orch, &parent).await.unwrap();
            let carry::Carry::Reopened(why) = outcome else {
                panic!("{kind:?}: a key-tapped acceptance is asked again: {outcome:?}");
            };
            assert!(why.contains("signed"), "{kind:?}: {why}");
            let after = get(&orch, &card.id).await.unwrap().unwrap();
            assert_eq!(after.state, RequestState::Open, "{kind:?}");
            assert!(after
                .attempts
                .iter()
                .all(|attempt| attempt.acceptance.carried_from.is_none()));
            assert!(consumer.contexts.lock().unwrap().is_empty());
            assert_eq!(proof_attempts(&orch).await, vec![parent.id.clone()]);
            assert_eq!(ceremony(&orch, &challenge).await, CeremonyState::Consumed);
            assert_eq!(high_water(&orch).await, 7, "{kind:?}");

            assert!(submit(&orch, &after, &presented).await.is_err());
            let fresh = prepare(&orch, &after).await.unwrap();
            assert_ne!(fresh.ceremony_id, challenge.ceremony_id);
            let renewed =
                super::accepted(submit(&orch, &after, &authenticator.tap(&fresh, 8)).await)
                    .unwrap();
            assert_eq!(renewed.state, RequestState::Accepted, "{kind:?}");
            assert_eq!(proof_attempts(&orch).await.len(), 2);
        }
    }
}

mod keyed_secret_store_acts {
    use super::security_key_acceptance::{desktop, enroll, scope as key_scope, Authenticator};
    use super::*;
    use crate::security::secret_store_escrow::{
        self as escrow, KeyApproval, KeyedAct, RestoreRequest,
    };
    use crate::security::security_key_acts::{PresentedProof, Signer};
    use cairn_common::security_key::{ActAssertion, ActChallenge};
    use cairn_db::storage::secret_store_events;
    use cairn_db::storage::security_key_ceremonies::CeremonyId;
    use cairn_db::storage::security_key_effect_claims::{self as claims, ClaimOutcome};
    use cairn_secret_store::custody::MemoryCustody;
    use cairn_secret_store::{IssuedBy, SealedFileStore, SecretBackend, StoreState};
    use sha2::{Digest, Sha256};
    use zeroize::Zeroizing;

    enum Act {
        Issue,
        Reset,
        Restore { backup: Vec<u8>, code: String },
    }

    fn restore_request(backup: &[u8], code: &str) -> RestoreRequest {
        RestoreRequest {
            backup: backup.to_vec(),
            code: Zeroizing::new(code.to_string()),
            file_name: Some("store.cairnbackup".into()),
            allow_older: false,
            replace_existing: false,
        }
    }

    fn open(home: &std::path::Path, custody: &Arc<MemoryCustody>) -> Arc<SealedFileStore> {
        Arc::new(SealedFileStore::open(
            home,
            custody.clone(),
            std::time::Duration::from_secs(10),
        ))
    }

    fn ready() -> Arc<SealedFileStore> {
        let home = tempfile::tempdir().unwrap().keep();
        let store = open(&home, &Arc::new(MemoryCustody::new()));
        assert_eq!(store.state(), StoreState::Ready);
        store
    }

    fn lost() -> Arc<SealedFileStore> {
        let home = tempfile::tempdir().unwrap().keep();
        let custody = Arc::new(MemoryCustody::new());
        drop(open(&home, &custody));
        custody.forget();
        let store = open(&home, &custody);
        assert_eq!(store.state(), StoreState::KeyLost);
        store
    }

    fn on_disk(store: &SealedFileStore) -> Option<Vec<u8>> {
        std::fs::read(store.path()).ok()
    }

    async fn challenge_for(orch: &Orchestrator, act: &Act) -> ActChallenge {
        let scope = key_scope(orch);
        match act {
            Act::Issue => {
                let act = KeyedAct::IssueRecoveryCode {
                    replacing_code_id: None,
                };
                escrow::prepare_with_key(orch, &scope, Signer::SecurityKey, act).await
            }
            Act::Reset => {
                escrow::prepare_with_key(orch, &scope, Signer::SecurityKey, KeyedAct::Reset).await
            }
            Act::Restore { backup, code } => {
                let request = restore_request(backup, code);
                let act = KeyedAct::Restore(&request);
                escrow::prepare_with_key(orch, &scope, Signer::SecurityKey, act).await
            }
        }
        .map(super::security_key_acceptance::fido)
        .unwrap()
    }

    async fn perform(
        orch: &Orchestrator,
        store: &Arc<SealedFileStore>,
        act: &Act,
        presented: &ActAssertion,
    ) -> Result<(), String> {
        let scope = key_scope(orch);
        let (_, template) = desktop();
        let presented = PresentedProof::SecurityKey(presented.clone());
        let key = KeyApproval {
            scope: &scope,
            presented: &presented,
            template: &template,
        };
        let store = store.clone();
        match act {
            Act::Issue => escrow::issue_recovery_code_with_key_on(orch, store, None, key)
                .await
                .map(drop),
            Act::Reset => escrow::reset_with_key_on(orch, store, key).await.map(drop),
            Act::Restore { backup, code } => {
                escrow::restore_with_key_on(orch, store, restore_request(backup, code), key)
                    .await
                    .map(drop)
                    .map_err(|refused| refused.message)
            }
        }
    }

    async fn claim_of(
        orch: &Orchestrator,
        challenge: &ActChallenge,
    ) -> Option<(ClaimOutcome, String)> {
        let id = CeremonyId::parse(&challenge.ceremony_id).unwrap();
        claims::get(&orch.db.local, &key_scope(orch), &id)
            .await
            .unwrap()
            .map(|claim| (claim.outcome, claim.act.to_string()))
    }

    #[tokio::test]
    async fn a_key_tap_claims_each_store_act_once_and_settles_it_from_the_store() {
        let orch = fixture().await;
        let [authenticator, _] = Authenticator::both();
        enroll(&orch, &authenticator).await;
        let (principal, appearance) = desktop();
        let source = ready();
        let code = source
            .issue_recovery_code(
                &IssuedBy {
                    principal,
                    appearance,
                },
                None,
            )
            .unwrap()
            .display()
            .to_string();
        let backup = source.snapshot_bytes().unwrap();
        let cases = [
            (
                Act::Issue,
                ready(),
                ClaimOutcome::Done,
                "issue_recovery_code",
            ),
            (Act::Reset, ready(), ClaimOutcome::Refused, "reset"),
            (Act::Reset, lost(), ClaimOutcome::Done, "reset"),
            (
                Act::Restore { backup, code },
                ready(),
                ClaimOutcome::Done,
                "restore",
            ),
        ];
        let mut counter = 0;
        for (act, store, outcome, name) in cases {
            let before = on_disk(&store);
            let challenge = challenge_for(&orch, &act).await;
            let mut forged = challenge.clone();
            forged.client_data_hash = Sha256::digest(b"").into();
            counter += 1;
            let refused = perform(&orch, &store, &act, &authenticator.tap(&forged, counter)).await;
            assert!(refused.is_err(), "{name}: {refused:?}");
            assert_eq!(
                on_disk(&store),
                before,
                "{name}: a refused tap touched the store"
            );
            assert_eq!(claim_of(&orch, &challenge).await, None, "{name}");

            let challenge = challenge_for(&orch, &act).await;
            counter += 1;
            let presented = authenticator.tap(&challenge, counter);
            let result = perform(&orch, &store, &act, &presented).await;
            assert_eq!(
                result.is_ok(),
                outcome == ClaimOutcome::Done,
                "{name}: {result:?}"
            );
            let settled = Some((outcome, name.to_string()));
            assert_eq!(claim_of(&orch, &challenge).await, settled, "{name}");
            let after = on_disk(&store);
            let replayed = perform(&orch, &store, &act, &presented).await;
            assert!(replayed.is_err(), "{name}: {replayed:?}");
            assert_eq!(on_disk(&store), after, "{name}: a replayed tap acted again");
            assert_eq!(claim_of(&orch, &challenge).await, settled, "{name}");
        }
        let journaled = secret_store_events::list(&orch.db.local, 20).await.unwrap();
        assert_eq!(journaled.len(), 3, "one entry per act done");
        for event in journaled {
            assert_eq!(
                event.appearance.evidence().verification.method(),
                VerificationMethod::Fido2SecurityKeyUserPresence
            );
        }
    }
}

#[tokio::test]
async fn ordinary_scratch_grant_waits_for_resolution_and_refuses_a_resolved_issue() {
    let orch = fixture().await;
    let db = &orch.db.local;
    let guard = crate::issues::crud::lock_resolution(db, "issue").await;
    let grant = crate::node_scratch::grant_for_job(&orch, db, "job");
    tokio::pin!(grant);
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut grant)
            .await
            .is_err(),
        "scratch lookup returned while the resolution guard was held"
    );
    drop(guard);
    let (_, resolved) = grant.await.unwrap().expect("the live node has scratch");
    assert_eq!(resolved.scratch.issue_id.as_deref(), Some("issue"));

    sql(&orch, "UPDATE issues SET status='done' WHERE id='issue'").await;
    let error = crate::node_scratch::grant_for_job(&orch, db, "job")
        .await
        .unwrap_err();
    assert!(error.contains("cannot open writable scratch"), "{error}");
}

fn invoke_appearance(
    principal: PrincipalRef,
    transport: AppearanceTransport,
    method: VerificationMethod,
    credential: Option<&str>,
    status: VerificationStatus,
) -> AppearanceSnapshot {
    let (issuer, subject) = match &principal {
        PrincipalRef::Human {
            issuer, subject, ..
        } if method == VerificationMethod::JwtOperator => {
            (Some(issuer.clone()), Some(subject.clone()))
        }
        _ => (None, None),
    };
    let verification = VerificationRecord::new(
        method,
        status,
        issuer,
        subject,
        None,
        credential.map(|credential| CredentialRef::new(credential).unwrap()),
        VerificationStrength::new("local_shared_secret").unwrap(),
        1,
        if method == VerificationMethod::JwtOperator {
            vec![cairn_common::identity::ProofAlgorithm::Ed25519]
        } else {
            Vec::new()
        },
    )
    .unwrap();
    let address = match &principal {
        PrincipalRef::Machine { device_id } => Address::Desktop {
            device_id: device_id.clone(),
        },
        _ => Address::Invoke { origin: None },
    };
    let evidence = AppearanceEvidence::new(transport, address, verification, 1, None).unwrap();
    AppearanceSnapshot::new(principal, evidence, vec![], None).unwrap()
}

#[tokio::test]
async fn only_an_operator_origin_files_and_only_an_adopt() {
    let authority = InvokeAuthority::new();
    let machine = PrincipalRef::Machine {
        device_id: "test-device".into(),
    };
    let person = PrincipalRef::Human {
        issuer: "https://auth.example".into(),
        subject: "owner".into(),
        organization: Some("org".into()),
    };
    let desktop = |credential: &str, status| {
        invoke_appearance(
            machine.clone(),
            AppearanceTransport::AuthenticatedDesktop,
            VerificationMethod::DesktopCredential,
            Some(credential),
            status,
        )
    };
    let signed_in = |transport| {
        invoke_appearance(
            person.clone(),
            transport,
            VerificationMethod::JwtOperator,
            None,
            VerificationStatus::Verified,
        )
    };
    for (principal, appearance) in [
        operator(),
        (
            person.clone(),
            signed_in(AppearanceTransport::AuthenticatedOperator),
        ),
    ] {
        assert!(authority.operator_origin(principal, appearance).is_ok());
    }
    for (why, principal, appearance) in [
        (
            "runner session",
            machine.clone(),
            desktop("runner_session_token", VerificationStatus::Verified),
        ),
        (
            "member invoke",
            person.clone(),
            signed_in(AppearanceTransport::NonOperatorInvoke),
        ),
        (
            "unverified local call",
            machine.clone(),
            invoke_appearance(
                machine.clone(),
                AppearanceTransport::LocalInvoke,
                VerificationMethod::DesktopCredential,
                None,
                VerificationStatus::None,
            ),
        ),
        (
            "another principal",
            PrincipalRef::Machine {
                device_id: "other-device".into(),
            },
            desktop("desktop_operator_credential", VerificationStatus::Verified),
        ),
    ] {
        assert!(
            authority.operator_origin(principal, appearance).is_err(),
            "{why}"
        );
    }

    let orch = fixture().await;
    let (principal, appearance) = operator();
    let origin = authority.operator_origin(principal, appearance).unwrap();
    let filer = Filer::Operator {
        origin: &origin,
        from: OperatorSource::Issue("issue"),
    };
    let update = upstream_contribution::encode(&upstream_contribution::Filing {
        act: ContributionAct::Update,
        project_id: "project".into(),
        execution_id: "execution".into(),
        contribution: crate::models::ContributionTarget {
            contribution_id: "c".into(),
            upstream_full_name: "jundot/omlx".into(),
            pr_number: 5780,
            head_repository: "bleugreen/omlx".into(),
            head_ref: "perf/x".into(),
            base_ref: "main".into(),
        },
        branch: Some("agent/x".into()),
        reply: None,
    })
    .unwrap();
    let mut contribution = input(RequestKind::UpstreamContribution, None, "push it");
    contribution.waiting.clear();
    let refusal = file_frozen(&orch, filer, contribution, update.clone())
        .await
        .unwrap_err();
    assert!(refusal.contains("only the adopt act"), "{refusal}");
    let refusal = file_frozen(
        &orch,
        filer,
        input(RequestKind::Rebuild, None, "rebuild"),
        update,
    )
    .await
    .unwrap_err();
    assert!(refusal.contains("only the adopt act"), "{refusal}");
    register(&orch, RequestKind::Rebuild);
    assert!(file(
        &orch,
        &CallbackRequest::default(),
        input(RequestKind::Rebuild, None, "no run")
    )
    .await
    .is_err());
    assert_eq!(
        orch.db
            .local
            .query_opt_i64("SELECT COUNT(*) FROM requests", ())
            .await
            .unwrap(),
        Some(0)
    );
}

#[cfg(unix)]
mod queued_raw_act_resolution;
#[cfg(unix)]
mod upstream_contribution_open;
#[cfg(unix)]
mod upstream_contribution_stewardship;
#[cfg(unix)]
mod upstream_cut;
