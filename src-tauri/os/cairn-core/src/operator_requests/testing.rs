use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use cairn_common::identity::{
    Address, AppearanceEvidence, AppearanceSnapshot, AppearanceTransport, CredentialRef,
    PrincipalRef, VerificationMethod, VerificationRecord, VerificationStatus, VerificationStrength,
    DEVICE_OWNER_AUTHENTICATION_ISSUER,
};
use cairn_common::protocol::CallbackRequest;
use cairn_common::requests::*;
use cairn_core_base::db::DbState;
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{LocalDb, SearchIndex};

use super::registry::{self, ActorFacts, ConsumerReport, ExecutorTarget, RequestConsumer};
use super::{accept, file, AcceptOutcome, AcceptedRequestContext, InvokeAuthority};
use crate::orchestrator::{Orchestrator, OrchestratorBuilder};
use cairn_domain::commit_refusal::CommitRefusal;
use serde_json::json;

pub async fn sql(orch: &Orchestrator, statement: &str) {
    orch.db.local.execute(statement, ()).await.unwrap();
}

pub async fn fixture() -> Orchestrator {
    capturing_fixture().await.0
}

pub async fn capturing_fixture() -> (
    Orchestrator,
    Arc<cairn_core_base::services::testing::CapturingEmitter>,
) {
    capturing_fixture_with_model_tools(Arc::new(cairn_models::subscription::Unsubscribed), None)
        .await
}

pub async fn capturing_fixture_with_model_tools(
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

pub fn callback(run: &str) -> CallbackRequest {
    CallbackRequest {
        run_id: Some(run.into()),
        ..Default::default()
    }
}

pub fn device_owner(verified_at_ms: i64) -> (PrincipalRef, AppearanceSnapshot) {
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
    let appearance = AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
    (principal, appearance)
}

pub async fn accept_as(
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

pub fn accepted(outcome: Result<AcceptOutcome, String>) -> Result<OperatorRequest, String> {
    match outcome? {
        AcceptOutcome::Accepted { request } => Ok(request),
        AcceptOutcome::Changed { summary, .. } => Err(format!("changed: {summary}")),
    }
}

pub fn commit(letter: char) -> String {
    letter.to_string().repeat(40)
}

pub const PRINTED: &str = "93c7ec699fc2";

pub fn printed_commit() -> String {
    format!("{PRINTED}{}", "d".repeat(28))
}

pub fn shared(digit: char) -> String {
    format!("abcdef{}", digit.to_string().repeat(34))
}

pub fn history() -> [String; 4] {
    [commit('a'), printed_commit(), commit('b'), commit('c')]
}

pub struct TestConsumer {
    pub kind: RequestKind,
    pub facts: Mutex<ActorFacts>,
    pub contexts: Mutex<Vec<AcceptedRequestContext>>,
    pub dispatch_error: Mutex<Option<String>>,
    pub facts_error: Mutex<Option<String>>,
}

impl TestConsumer {
    pub fn new(kind: RequestKind) -> Arc<Self> {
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
    pub fn context(&self) -> AcceptedRequestContext {
        let contexts = self.contexts.lock().unwrap();
        let c = contexts
            .last()
            .expect("dispatch must receive a checked context");
        c.clone()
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
        self.contexts.lock().unwrap().push(context.clone());
        if let Some(error) = self.dispatch_error.lock().unwrap().clone() {
            return Err(error);
        }
        Ok(())
    }
}

pub fn register(orch: &Orchestrator, kind: RequestKind) -> Arc<TestConsumer> {
    let c = TestConsumer::new(kind);
    orch.operator_requests.register(c.clone()).unwrap();
    c
}

pub fn input(kind: RequestKind, target: Option<&str>, rationale: &str) -> FileOperatorRequest {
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

pub async fn file_rebuild(orch: &Orchestrator, run: &str, rationale: &str) -> OperatorRequest {
    file(
        orch,
        &callback(run),
        input(RequestKind::Rebuild, None, rationale),
    )
    .await
    .unwrap()
    .request
}

pub fn operator() -> (PrincipalRef, AppearanceSnapshot) {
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

pub async fn invoke_authority() -> InvokeAuthority {
    fixture().await.take_invoke_authority().unwrap()
}
