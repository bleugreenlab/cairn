use cairn_common::adapter_bundle;
use cairn_common::authorization::AuthorityMutation::{Create, Update};
use cairn_common::executor_protocol::AdapterStageOutcome;
use cairn_common::executor_protocol::EdgeId;
use cairn_common::executor_protocol::StageFile;
use cairn_common::identity::PrincipalRef;
use cairn_core::buckets::testing::{callback, fixture, sql, upload};
use cairn_core::internal::fleet::containment_gate::EdgeWitness;
use cairn_core::internal::orchestrator::decide::DecisionFailure;
use cairn_core::internal::orchestrator::decide_adapters::*;
use cairn_core::internal::orchestrator::inference_route::AdapterHost;
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::models::decision::DecisionQuestion;
use cairn_core::models::decision::QuestionKind;
use cairn_core_base::storage::RowExt;
use cairn_fleet::model_room::AdapterStageRequest;
use cairn_fleet::model_room::AdapterStageTarget;
use std::collections::HashSet;
use std::sync::Mutex;
use std::time::Duration;
use std::time::Instant;

const URI: &str = "cairn://p/project/devops/buckets/data/gate";
const CONFIG: &[u8] =
    br#"{"base_model_name_or_path":"/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/"}"#;

fn question(name: &str, adapter: Option<&str>) -> DecisionQuestion {
    DecisionQuestion {
        name: name.into(),
        instructions: "Is it?".into(),
        kind: QuestionKind::Predicate,
        adapter: adapter.map(str::to_string),
    }
}

fn caller(run: &str) -> DecideCaller {
    DecideCaller {
        request: callback(run),
        project_key: Some("project".into()),
    }
}

async fn bundle(orch: &Orchestrator, prefix: &str, weights: &[u8]) {
    upload(
        orch,
        "thread-run",
        "b1",
        &format!("{prefix}/adapter_config.json"),
        Create,
        CONFIG,
    )
    .await
    .unwrap();
    upload(
        orch,
        "thread-run",
        "b1",
        &format!("{prefix}/adapter_model.safetensors"),
        Create,
        weights,
    )
    .await
    .unwrap();
}

async fn events(orch: &Orchestrator, kind: &str) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT scope_json FROM object_grant_events WHERE kind = ?1 ORDER BY id",
            vec![cairn_core::buckets::text(kind)],
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn used_reasons(orch: &Orchestrator) -> Vec<String> {
    orch.db
        .local
        .query_all(
            "SELECT reason FROM object_grant_events WHERE kind = 'used' ORDER BY id",
            (),
            |row| row.text(0),
        )
        .await
        .unwrap()
}

async fn all_rows(orch: &Orchestrator) -> String {
    orch.db
            .local
            .query_all(
                "SELECT coalesce(principal_json,'') || coalesce(scope_json,'') || coalesce(reason,'') FROM object_grant_events",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .join("\n")
}

async fn resolved(
    orch: &Orchestrator,
    run: &str,
    uri: &str,
) -> Result<BucketAdapters, DecisionFailure> {
    let mut adapter = Some(uri.to_string());
    let mut questions = vec![question("q", None)];
    resolve(orch, Some(&caller(run)), &mut adapter, &mut questions)
        .await
        .map(Option::unwrap)
}

fn refusal(result: Result<BucketAdapters, DecisionFailure>) -> String {
    match result {
        Err(DecisionFailure::Unanswerable(text)) => text,
        other => panic!("{other:?}"),
    }
}

fn host(engine: Option<cairn_inference::profile::Server>, keyed: bool) -> AdapterHost {
    AdapterHost {
        executor: "bginf-studio".into(),
        deployment: "inkling-2-mini-4bit-omlx".into(),
        model_names: vec![
            "thinkingmachines/Inkling-2-Mini".into(),
            "mlx-community/Inkling-2-Mini-oQ4e-mtp".into(),
        ],
        engine,
        native: true,
        keyed,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_call_that_expires_behind_another_stage_mints_nothing_and_sends_nothing() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let key = (
        ENDPOINT.to_string(),
        adapters.resolved[0].content_key.clone(),
    );
    let gate = orch.decision_staged_adapters.gate(&key);
    let held = gate.lock().await;
    let issued = events(&orch, "issued").await.len();
    let worker = orch.clone();
    let (refused, stager) = tokio::task::spawn_blocking(move || {
        let stager = Scripted::default();
        let deadline = Some(Instant::now() + Duration::from_millis(100));
        let refused =
            run_call_until(&worker, &adapters, &stager, &HashSet::new(), deadline).unwrap_err();
        (refused, stager)
    })
    .await
    .unwrap();
    drop(held);
    assert!(
        matches!(&refused, DecisionFailure::Failed(text) if text.contains("deadline passed")),
        "{refused:?}"
    );
    assert!(stager.staged.lock().unwrap().is_empty());
    assert!(stager.reloads.lock().unwrap().is_empty());
    assert_eq!(
        events(&orch, "issued").await.len(),
        issued,
        "no grant was minted"
    );
}

#[test]
fn only_a_route_carrying_its_deployments_key_is_keyed() {
    use cairn_common::executor_protocol::DeploymentApiKey;
    use cairn_core::internal::orchestrator::inference_route::route_carries_key;
    let key = DeploymentApiKey::new("secret".into());
    let carrying = vec![("Authorization".to_string(), key.bearer())];
    assert!(route_carries_key(&carrying, Some(&key)));
    assert!(!route_carries_key(&[], Some(&key)));
    assert!(!route_carries_key(&carrying, None));
    let other = vec![("authorization".to_string(), "Bearer other".to_string())];
    assert!(!route_carries_key(&other, Some(&key)));
}

#[test]
fn reserved_names_and_malformed_uris_are_refused_where_they_are_written() {
    let problems = adapter_problems(
        Some("bucket-0123456789abcdef"),
        &[
            question("a", Some("bucket-anything")),
            question("b", Some("dinkling-gate25")),
            question("c", Some("cairn://p/project/devops/buckets/data")),
            question("d", Some(URI)),
        ],
    );
    assert_eq!(problems.len(), 3, "{problems:?}");
    assert!(
        problems[0].starts_with("adapter `bucket-0123456789abcdef`: `bucket-…` names are reserved")
    );
    assert!(problems[1].starts_with("question 'a' adapter"));
    assert!(
        problems[2].contains("names a whole bucket"),
        "{}",
        problems[2]
    );
    assert!(names_bucket_uri(None, &[question("d", Some(URI))]));
    assert!(!names_bucket_uri(Some("dinkling-gate25"), &[]));
}

#[tokio::test]
async fn a_uri_needs_a_calling_run_in_its_own_project() {
    let (orch, _) = fixture().await;
    let mut adapter = Some(URI.to_string());
    let refused = resolve(&orch, None, &mut adapter, &mut [])
        .await
        .err()
        .unwrap();
    assert_eq!(
        refused,
        DecisionFailure::Unanswerable("bucket adapters need a calling run".into())
    );
    let elsewhere = "cairn://p/other/devops/buckets/data/gate";
    let text = refusal(resolved(&orch, "thread-run", elsewhere).await);
    assert!(
        text.contains("only from its own project (project)"),
        "{text}"
    );
    assert!(
        all_rows(&orch).await.is_empty(),
        "nothing was listed or journaled"
    );
}

#[tokio::test]
async fn a_bundle_resolves_to_its_content_key_pinned_to_the_live_bindings() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    bundle(&orch, "gate2", b"other weights").await;
    let mut adapter = None;
    let second = format!("{URI}2");
    let mut questions = vec![
        question("a", Some(URI)),
        question("b", Some(&second)),
        question("c", Some("dinkling-gate25")),
    ];
    let adapters = resolve(
        &orch,
        Some(&caller("thread-run")),
        &mut adapter,
        &mut questions,
    )
    .await
    .unwrap()
    .unwrap();
    assert_eq!(adapters.resolved.len(), 2);
    let first = adapters
        .resolved
        .iter()
        .find(|resolved| resolved.uri == URI)
        .unwrap();
    assert!(adapter_bundle::is_content_key(&first.content_key));
    assert_eq!(first.questions, vec!["a".to_string()]);
    assert_eq!(first.files.len(), 2);
    assert_eq!(
        first.declared_bases,
        vec!["/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/".to_string()]
    );
    assert_eq!(
        questions[0].adapter.as_deref(),
        Some(first.content_key.as_str())
    );
    assert_ne!(questions[0].adapter, questions[1].adapter);
    assert!(adapter_bundle::is_content_key(
        questions[1].adapter.as_deref().unwrap()
    ));
    assert_eq!(questions[2].adapter.as_deref(), Some("dinkling-gate25"));
    assert_eq!(
        events(&orch, "served").await.len(),
        2,
        "each config read is served"
    );
}

#[tokio::test]
async fn restricted_buckets_are_refused_and_confidential_ones_staged() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    sql(
        &orch,
        "UPDATE buckets SET sensitivity = 'confidential' WHERE id = 'b1'",
    )
    .await;
    resolved(&orch, "thread-run", URI).await.unwrap();
    sql(
        &orch,
        "UPDATE buckets SET sensitivity = 'restricted' WHERE id = 'b1'",
    )
    .await;
    let text = refusal(resolved(&orch, "thread-run", URI).await);
    assert!(text.contains("restricted bucket"), "{text}");
}

#[tokio::test]
async fn an_unauthorized_caller_learns_nothing_about_sensitivity() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let open = refusal(resolved(&orch, "other-run", URI).await);
    sql(
        &orch,
        "UPDATE buckets SET sensitivity = 'restricted' WHERE id = 'b1'",
    )
    .await;
    let restricted = refusal(resolved(&orch, "other-run", URI).await);
    assert_eq!(open, restricted);
    assert!(!open.contains("restricted"), "{open}");
    assert!(events(&orch, "served").await.is_empty());
    assert!(events(&orch, "used").await.is_empty());
}

#[tokio::test]
async fn a_prefix_holding_anything_else_is_refused() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    upload(&orch, "thread-run", "b1", "gate/model.pkl", Create, b"x")
        .await
        .unwrap();
    let text = refusal(resolved(&orch, "thread-run", URI).await);
    assert!(
        text.contains("`model.pkl` is not part of an adapter bundle"),
        "{text}"
    );
}

#[test]
fn only_a_keyed_omlx_deployment_on_the_adapters_own_base_is_admitted() {
    use cairn_inference::profile::Server;
    let adapter = |base: &str| ResolvedAdapter {
        uri: URI.into(),
        bucket_id: "b1".into(),
        prefix: vec!["gate".into()],
        content_key: "bucket-0123456789abcdef".into(),
        digest: "0".repeat(64),
        files: Vec::new(),
        declared_bases: vec![base.into()],
        total_bytes: 0,
        questions: Vec::new(),
    };
    let gate25 = adapter("/Users/dev/models/Inkling-2-Mini-oQ4e-mtp/");
    admit(
        &host(Some(Server::Omlx), true),
        std::slice::from_ref(&gate25),
    )
    .unwrap();
    let container = AdapterHost {
        native: false,
        ..host(Some(Server::Omlx), true)
    };
    assert!(admit(&container, std::slice::from_ref(&gate25)).is_err());
    let keyless = "this deployment's engine has no API key, so anything that can reach it could use a staged adapter";
    for (engine, keyed) in [
        (Some(Server::MlxLm), true),
        (Some(Server::Omlx), false),
        (None, true),
    ] {
        assert_eq!(
            admit(&host(engine, keyed), std::slice::from_ref(&gate25)).unwrap_err(),
            keyless
        );
    }
    let base = admit(
        &host(Some(Server::Omlx), true),
        &[adapter("/Users/dev/models/Inkling-2-Mini-Base")],
    )
    .unwrap_err();
    assert!(
        base.contains("was trained on `inkling-2-mini-base`"),
        "{base}"
    );
    assert!(
        base.contains("`mlx-community/Inkling-2-Mini-oQ4e-mtp`"),
        "{base}"
    );
}

#[test]
fn a_head_is_eligible_only_with_its_platforms_containment_evidence() {
    let every = |edge| Ok(witness_of(edge));
    let tls_unmeasured = |edge| match edge {
        EdgeId::KernelTlsAttach => Err("KernelTlsAttach unmeasured".to_string()),
        edge => Ok(witness_of(edge)),
    };
    let mask_ambient = |edge| match edge {
        EdgeId::ExecutorInferenceRead => Err("reads Ambient".to_string()),
        edge => Ok(witness_of(edge)),
    };
    assert_eq!(inference_containment("macos", every), Ok(vec![witness()]));
    assert_eq!(
        inference_containment("macos", tls_unmeasured),
        Ok(vec![witness()])
    );
    assert_eq!(
        inference_containment("macos", mask_ambient),
        Err("reads Ambient".into())
    );
    assert_eq!(
        inference_containment("linux", every),
        Ok(vec![witness(), witness_of(EdgeId::KernelTlsAttach)])
    );
    assert_eq!(
        inference_containment("linux", tls_unmeasured),
        Err("KernelTlsAttach unmeasured".into())
    );
    assert_eq!(
        inference_containment("linux", mask_ambient),
        Err("reads Ambient".into())
    );
    assert!(inference_containment("windows", every).is_err());
}

fn witness() -> EdgeWitness {
    witness_of(EdgeId::ExecutorInferenceRead)
}

fn witness_of(edge: EdgeId) -> EdgeWitness {
    EdgeWitness {
        edge,
        executor_build_id: "b".into(),
        boot_generation: "g".into(),
        fingerprint: "f".into(),
        measured_at_unix_ms: 7,
    }
}

#[tokio::test]
async fn grants_stop_at_the_deadline_before_minting() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let issued = events(&orch, "issued").await.len();
    let past = Instant::now().checked_sub(Duration::from_millis(1));
    assert!(past.is_some());
    let refused = grants(
        &orch,
        &adapters.actor,
        &adapters.resolved[0],
        true,
        None,
        past,
    )
    .await
    .err()
    .unwrap();
    assert!(
        matches!(&refused, DecisionFailure::Failed(text) if text.contains("deadline passed")),
        "{refused:?}"
    );
    assert_eq!(events(&orch, "issued").await.len(), issued);
}

#[derive(Default)]
struct Scripted {
    staged: Mutex<Vec<(String, Vec<StageFile>)>>,
    targets: Mutex<Vec<AdapterStageTarget>>,
    reloads: Mutex<Vec<String>>,
    gates: Mutex<std::collections::VecDeque<Result<Vec<EdgeWitness>, String>>>,
    gated: Mutex<usize>,
    fail: Option<String>,
    blind: bool,
}

impl AdapterStager for Scripted {
    fn containment(&self, _target: &AdapterStageTarget) -> Result<Vec<EdgeWitness>, String> {
        *self.gated.lock().unwrap() += 1;
        self.gates
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or_else(|| Ok(vec![witness()]))
    }

    fn stage(
        &self,
        target: &AdapterStageTarget,
        request: AdapterStageRequest,
        _within: Duration,
    ) -> Result<AdapterStageOutcome, String> {
        self.targets.lock().unwrap().push(target.clone());
        self.staged
            .lock()
            .unwrap()
            .push((request.content_key, request.files));
        Ok(match &self.fail {
            Some(reason) => AdapterStageOutcome::Failed {
                reason: reason.clone(),
            },
            None => AdapterStageOutcome::Staged {
                already_present: false,
                bytes: 1,
            },
        })
    }

    fn reload(&self, content_key: &str, _within: Duration) -> Result<Vec<String>, String> {
        self.reloads.lock().unwrap().push(content_key.to_string());
        Ok(if self.blind {
            Vec::new()
        } else {
            vec![content_key.to_string()]
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_paired_linux_head_whose_inference_enrollment_is_detached_is_refused_unstaged() {
    use cairn_common::executor_protocol::{MachineRole, RemotePlatform};
    use cairn_config::fleet::{FleetConfig, InferenceHostBinding, RemoteExecutorConfig};

    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let issued = events(&orch, "issued").await.len();
    let used = events(&orch, "used").await.len();

    let mut config = FleetConfig::default();
    for (id, account) in [("linux-head", "general"), ("linux-serving", "inference")] {
        let mut executor: RemoteExecutorConfig = serde_json::from_value(serde_json::json!({
            "host": "linux-head", "sshUser": account,
            "binaryPath": "/opt/cairn-exec", "cairnHome": format!("/home/{account}/.cairn"),
            "executorId": id, "deviceId": format!("{id}-device"),
            "displayName": id, "projectIds": []
        }))
        .unwrap();
        executor.platform = RemotePlatform::LinuxX86_64;
        config.remote_executors.insert(id.into(), executor);
        config
            .remote_host_identities
            .insert(id.into(), "physical-host".into());
    }
    config.set_machine_role("linux-serving", MachineRole::InferenceOnly);
    config.inference_host_bindings.insert(
        "linux-head".into(),
        InferenceHostBinding {
            general_device_id: "linux-head-device".into(),
            inference_executor_id: "linux-serving".into(),
            inference_device_id: "linux-serving-device".into(),
            host_identity: "physical-host".into(),
        },
    );
    assert_eq!(
        config.bound_inference_executor("linux-head"),
        Ok(Some("linux-serving"))
    );
    orch.fleet.hydrate_inference_routes(&config);

    let mut target = host(Some(cairn_inference::profile::Server::Omlx), true);
    target.executor = "linux-head".into();
    let worker = orch.clone();
    tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            let result = worker
                .stage_bucket_adapters(&adapters, &target, ENDPOINT, &stager, None)
                .map(|staged| staged.uses);
            assert!(stager.staged.lock().unwrap().is_empty());
            assert!(stager.reloads.lock().unwrap().is_empty());
            assert_eq!(*stager.gated.lock().unwrap(), 0);
            assert!(
                matches!(&result, Err(DecisionFailure::Unanswerable(reason))
                    if reason == "linux-head cannot take bucket adapters: linux-head's inference-only enrollment linux-serving is not attached"),
                "{result:?}"
            );
        })
        .await
        .unwrap();
    assert_eq!(events(&orch, "issued").await.len(), issued);
    assert_eq!(events(&orch, "used").await.len(), used);
}

const ENDPOINT: &str = "http://10.20.20.42:8000/v1/systemone";

fn run_call(
    orch: &Orchestrator,
    adapters: &BucketAdapters,
    stager: &Scripted,
    force: &HashSet<String>,
) -> Result<Vec<AdapterUse>, DecisionFailure> {
    run_call_until(orch, adapters, stager, force, None)
}

fn run_call_until(
    orch: &Orchestrator,
    adapters: &BucketAdapters,
    stager: &Scripted,
    force: &HashSet<String>,
    deadline: Option<Instant>,
) -> Result<Vec<AdapterUse>, DecisionFailure> {
    let head = AdapterStageTarget::Head {
        executor: "bginf-studio".into(),
        colocated_with_runner: true,
    };
    run_call_on(orch, adapters, stager, force, deadline, &head)
}

fn run_call_on(
    orch: &Orchestrator,
    adapters: &BucketAdapters,
    stager: &Scripted,
    force: &HashSet<String>,
    deadline: Option<Instant>,
    target: &AdapterStageTarget,
) -> Result<Vec<AdapterUse>, DecisionFailure> {
    let host = host(Some(cairn_inference::profile::Server::Omlx), true);
    let containment = [witness()];
    let call = AdapterCall {
        orch,
        adapters,
        host: &host,
        endpoint: ENDPOINT,
        stager,
        deadline,
        containment: &containment,
        target,
    };
    let ensured = call.ensure(force)?;
    call.journal(&ensured)
}

#[tokio::test(flavor = "multi_thread")]
async fn a_cold_call_stages_once_a_warm_one_stages_nothing_and_both_journal_a_use() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let key = adapters.resolved[0].content_key.clone();
    let worker = orch.clone();
    let (uses, stager, adapters) = tokio::task::spawn_blocking(move || {
        let stager = Scripted::default();
        let cold = run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap();
        let warm = run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap();
        let restaged =
            run_call(&worker, &adapters, &stager, &HashSet::from([key.clone()])).unwrap();
        ((cold, warm, restaged), stager, adapters)
    })
    .await
    .unwrap();
    let (cold, warm, restaged) = uses;
    assert_eq!(cold[0].staged, AdapterStaging::Cold);
    assert_eq!(warm[0].staged, AdapterStaging::Warm);
    assert_eq!(restaged[0].staged, AdapterStaging::Restaged);
    assert_eq!(stager.staged.lock().unwrap().len(), 2);
    assert_eq!(stager.reloads.lock().unwrap().len(), 2);
    let used = events(&orch, "used").await;
    assert_eq!(used.len(), 3, "every call journals its use, warm or cold");
    let scope: serde_json::Value = serde_json::from_str(&used[1]).unwrap();
    assert_eq!(scope["sha256"], cold[0].bundle_sha256.as_str());
    assert_eq!(
        scope["contentKey"],
        adapters.resolved[0].content_key.as_str()
    );
    assert_ne!(cold[0].use_id, warm[0].use_id);
    assert_eq!(warm[0].containment, vec![witness()]);
    assert_eq!(
        used_reasons(&orch).await,
        vec![witness().describe(); 3],
        "every use records the containment evidence as measured"
    );
    let file = stager.staged.lock().unwrap()[0].1[0].clone();
    let token = file
        .authorization
        .as_ref()
        .map(|header| header.expose().to_string())
        .unwrap();
    let rows = all_rows(&orch).await;
    let outcome = serde_json::to_string(&cold).unwrap();
    for secret in [token.as_str(), file.url.expose()] {
        assert!(!rows.contains(secret), "a grant reached the journal");
        assert!(!outcome.contains(secret), "a grant reached the outcome");
    }
}

fn dedicated_target() -> AdapterStageTarget {
    AdapterStageTarget::Dedicated(cairn_fleet::model_room::DedicatedStageTarget {
        host: "linux-head".into(),
        general: cairn_fleet::model_room::ColocatedEnrollment {
            executor_id: "linux-head".into(),
            device_id: "linux-head-device".into(),
        },
        session: cairn_fleet::model_room::InferenceWitnessSession {
            executor_id: "linux-serving".into(),
            device_id: "linux-serving-device".into(),
            generation: 4,
            build: "b".into(),
        },
        colocated_with_runner: true,
        group: Vec::new(),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn evidence_gone_stale_before_a_stage_mints_nothing_and_sends_nothing() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let issued = events(&orch, "issued").await.len();
    let used = events(&orch, "used").await.len();
    let worker = orch.clone();
    let (refused, stager) = tokio::task::spawn_blocking(move || {
            let stager = Scripted::default();
            stager.gates.lock().unwrap().push_back(Err(
                "linux-head cannot keep cells out of its inference directory (stale), so bucket adapters are not staged there".into(),
            ));
            let target = dedicated_target();
            let refused =
                run_call_on(&worker, &adapters, &stager, &HashSet::new(), None, &target)
                    .unwrap_err();
            (refused, stager)
        })
        .await
        .unwrap();
    assert!(
        matches!(&refused, DecisionFailure::Unanswerable(text) if text.contains("(stale)")),
        "{refused:?}"
    );
    assert_eq!(
        *stager.gated.lock().unwrap(),
        1,
        "re-gated before the stage"
    );
    assert!(stager.staged.lock().unwrap().is_empty());
    assert_eq!(events(&orch, "issued").await.len(), issued);
    assert_eq!(events(&orch, "used").await.len(), used, "nothing was used");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_dedicated_stage_names_the_inference_executor_as_holder() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let issued_before = events(&orch, "issued").await.len();
    let worker = orch.clone();
    let fresh = EdgeWitness {
        fingerprint: "at the stage".into(),
        ..witness()
    };
    let gate = fresh.clone();
    let (uses, stager) = tokio::task::spawn_blocking(move || {
        let stager = Scripted::default();
        stager.gates.lock().unwrap().push_back(Ok(vec![gate]));
        let target = dedicated_target();
        let uses =
            run_call_on(&worker, &adapters, &stager, &HashSet::new(), None, &target).unwrap();
        (uses, stager)
    })
    .await
    .unwrap();
    assert_eq!(uses[0].staged, AdapterStaging::Cold);
    assert_eq!(*stager.targets.lock().unwrap(), vec![dedicated_target()]);
    assert_eq!(
        uses[0].containment,
        vec![fresh.clone()],
        "the stage's own gate"
    );
    assert_eq!(used_reasons(&orch).await, vec![fresh.describe()]);
    let holder = uses[0].holder.clone().unwrap();
    assert_eq!(holder.executor_id, "linux-serving");
    assert_eq!(holder.generation, 4);
    assert_eq!(
        holder.principal,
        PrincipalRef::Machine {
            device_id: "linux-serving-device".into()
        }
    );
    let expected = serde_json::to_value(&holder).unwrap();
    let used = events(&orch, "used").await;
    let issued = events(&orch, "issued").await;
    assert!(issued.len() > issued_before);
    for scope in used.iter().chain(&issued[issued_before..]) {
        let scope: serde_json::Value = serde_json::from_str(scope).unwrap();
        assert_eq!(scope["holder"], expected, "{scope}");
    }
    let file = stager.staged.lock().unwrap()[0].1[0].clone();
    let rows = all_rows(&orch).await;
    assert!(
        !rows.contains(file.url.expose()),
        "a grant reached the journal"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_failed_or_unseen_stage_refuses_and_a_moved_binding_stages_nothing() {
    let (orch, _) = fixture().await;
    bundle(&orch, "gate", b"weights").await;
    let adapters = resolved(&orch, "thread-run", URI).await.unwrap();
    let worker = orch.clone();
    let (failed, blind, adapters) = tokio::task::spawn_blocking(move || {
        let failing = Scripted {
            fail: Some("sha mismatch".into()),
            ..Scripted::default()
        };
        let failed = run_call(&worker, &adapters, &failing, &HashSet::new()).unwrap_err();
        let unseen = Scripted {
            blind: true,
            ..Scripted::default()
        };
        let blind = run_call(&worker, &adapters, &unseen, &HashSet::new()).unwrap_err();
        (failed, blind, adapters)
    })
    .await
    .unwrap();
    assert!(
        matches!(&failed, DecisionFailure::Failed(text) if text.contains("sha mismatch")),
        "{failed:?}"
    );
    assert!(
        matches!(&blind, DecisionFailure::Unanswerable(text) if text.contains("restart it so its start script is re-rendered")),
        "{blind:?}"
    );

    upload(
        &orch,
        "thread-run",
        "b1",
        "gate/adapter_model.safetensors",
        Update,
        b"newer weights",
    )
    .await
    .unwrap();
    let worker = orch.clone();
    let (moved, stager) = tokio::task::spawn_blocking(move || {
        let stager = Scripted::default();
        (
            run_call(&worker, &adapters, &stager, &HashSet::new()).unwrap_err(),
            stager,
        )
    })
    .await
    .unwrap();
    assert!(
        matches!(&moved, DecisionFailure::Unanswerable(text) if text.ends_with("the prefix changed while staging; retry")),
        "{moved:?}"
    );
    assert!(stager.staged.lock().unwrap().is_empty());
}
