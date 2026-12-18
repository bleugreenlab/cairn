use crate::{fleet::residency, orchestrator::Orchestrator};
use async_trait::async_trait;
use cairn_common::executor_protocol::{ResidencyHolder, ResidentRelayGrant};
use cairn_common::wire_vocabulary::ResidentRuntimeAsset;
use cairn_fleet::lease_residency::LeaseResidency;
use cairn_fleet::project_services::{declaration::NativeLaunch, host::LeaseLaunchHost};
use cairn_fleet::resident_relay::RegisteredAuthority;
use std::sync::Arc;
use std::time::Duration;

#[async_trait]
impl LeaseLaunchHost for Orchestrator {
    fn residency(&self) -> Arc<dyn LeaseResidency> {
        self.residency_ports().clone()
    }

    fn runner_callback_url(&self) -> String {
        residency::runner_callback_url(self)
    }

    fn collect_sdk_assets(&self, assets: &mut Vec<ResidentRuntimeAsset>) -> Result<(), String> {
        crate::runtime::collect_runtime_package(
            "sdk",
            std::path::Path::new("service/node_modules/@cairn/sdk"),
            assets,
        )
    }

    fn refuse_runner_credentials(&self, env: &[(String, String)]) -> Result<(), String> {
        residency::refuse_runner_credentials(self, env)
    }

    fn register_relay(
        &self,
        executor_id: &str,
        holder: &ResidencyHolder,
        key: &str,
        authority: RegisteredAuthority,
    ) -> ResidentRelayGrant {
        self.fleet
            .resident_relays()
            .register(executor_id, holder, key, authority)
            .grant
    }

    fn machines(&self) -> Vec<cairn_fleet::project_services::types::MachineView> {
        super::supervisor::machine::attached_machines(self)
    }

    async fn wait_for_first_colocated_attach(&self, timeout: Duration) {
        self.fleet.wait_for_first_colocated_attach(timeout).await;
    }

    async fn record_native_launch(&self, service_key: &str, machine: &str, native: &NativeLaunch) {
        super::launches::record(
            self,
            super::launches::MachineServiceLaunch::resident(service_key, machine, native),
        )
        .await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use cairn_fleet::project_services::host::testing::echo_spec;
    use cairn_fleet::project_services::host::{LeaseHost, ServiceHost};
    use cairn_fleet::project_services::types::{HostEvent, LaunchSpec};
    use cairn_fleet::project_services::ServiceOwner;

    async fn next_stdout_frame(
        events: &mut tokio::sync::mpsc::UnboundedReceiver<HostEvent>,
        stderr: &mut String,
    ) -> serde_json::Value {
        let mut buffer = Vec::new();
        loop {
            let event = tokio::time::timeout(Duration::from_secs(60), events.recv())
                .await
                .unwrap_or_else(|_| panic!("no frame within 60s; stderr: {stderr}"))
                .unwrap_or_else(|| panic!("events closed; stderr: {stderr}"));
            match event {
                HostEvent::Stdout(bytes) => {
                    buffer.extend(bytes);
                    if let Some(end) = buffer.iter().position(|b| *b == b'\n') {
                        return serde_json::from_slice(&buffer[..end]).unwrap();
                    }
                }
                HostEvent::Stderr(bytes) => stderr.push_str(&String::from_utf8_lossy(&bytes)),
                HostEvent::MachineLost { .. } => {}
                HostEvent::Exited { code, detail, .. } => {
                    panic!("exited ({code:?}, {detail}) before a frame; stderr: {stderr}")
                }
            }
        }
    }

    /// The whole launch path with a real process: the lease, the confined
    /// resident process, the package and `@cairn/sdk` as runtime assets, the
    /// entry's bare import resolving, and the protocol over the real pipe.
    #[tokio::test]
    async fn the_echo_service_boots_answers_and_drains_as_a_real_process() {
        if cairn_sandbox::skip_without_nested_sandbox(
            "the_echo_service_boots_answers_and_drains_as_a_real_process",
        ) {
            return;
        }
        use crate::project_services::supervisor;
        use cairn_common::identity::PrincipalRef;
        use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
        use cairn_fleet::project_services::protocol::{CallerFrame, CallerKind};
        use cairn_fleet::project_services::state::ServiceRef;
        use cairn_fleet::project_services::types::CallRequest;
        let (orch, config) =
            crate::fleet::service_placement_testing::tests::attached_orchestrator().await;
        cairn_fleet::project_services::testing::seed_project(&orch.db.local).await;
        let checkout = config.path().join("planted-checkout");
        std::fs::create_dir_all(checkout.join(".cairn/services/planted")).unwrap();
        std::fs::write(
            checkout.join(".cairn/services/planted/service.yaml"),
            "name: Planted\n",
        )
        .unwrap();
        std::fs::write(
            checkout.join(".cairn/services/planted/main.ts"),
            "throw new Error('planted')",
        )
        .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace', repo_path = ?1 WHERE id = 'p'",
                (checkout.to_string_lossy().to_string(),),
            )
            .await
            .unwrap();
        let principal = PrincipalRef::Agent {
            node: "cairn://p/cairn/1/1/builder".into(),
            run_id: Some("workspace-service-smoke".into()),
        };
        let store = ProjectConfigStore::initialize(config.path(), "p", &principal).unwrap();
        let entry = |version: &str| {
            format!(
                r#"
import {{ serve }} from "@cairn/sdk/service";
serve({{ methods: {{ ping: (_params, ctx) => ({{ version: "{version}", source: ctx.service.source, cwd: process.cwd(), assets: process.env.CAIRN_RUNTIME_ASSETS, entry: import.meta.path }}) }} }});
"#
            )
        };
        let snapshot = store.snapshot().unwrap();
        let first = store
            .transaction(
                snapshot.sha(),
                &principal,
                "first service",
                &[
                    StoreEffect::Write {
                        path: "services/echo/service.yaml".into(),
                        bytes: b"name: Echo\n".to_vec(),
                    },
                    StoreEffect::Write {
                        path: "services/echo/main.ts".into(),
                        bytes: entry("v1").into_bytes(),
                    },
                ],
            )
            .unwrap();
        let (revision, listings) = supervisor::declarations(&orch, "p", &ServiceOwner::Project)
            .await
            .unwrap();
        assert_eq!(revision, first.sha());
        assert_eq!(
            listings.iter().map(|s| s.id.as_str()).collect::<Vec<_>>(),
            vec!["echo"]
        );
        let target = ServiceRef::project("p", "cairn", "echo");
        let request = || CallRequest {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: ServiceOwner::Project,
            service: "echo".into(),
            method: "ping".into(),
            params: serde_json::Value::Null,
            timeout: None,
            caller: CallerFrame {
                kind: CallerKind::Agent,
                acting_for: "cairn://p/cairn/1/1/builder".into(),
                agent: Some(principal.clone()),
                viewer: None,
                instrument: None,
            },
        };
        let answer = supervisor::call(&orch, request()).await.unwrap();
        assert_eq!(answer["version"], "v1");
        let before = target.status(&orch.project_services.supervisor).unwrap();
        assert_eq!(answer["source"], before.source_hash.clone().unwrap());
        let cwd = std::path::PathBuf::from(answer["cwd"].as_str().unwrap());
        let assets = std::path::PathBuf::from(answer["assets"].as_str().unwrap());
        assert!(cwd.starts_with(config.path().join("executor-home")));
        assert_eq!(assets, cwd.join("runtime-assets"));
        assert_eq!(
            std::path::PathBuf::from(answer["entry"].as_str().unwrap()),
            assets.join("service/main.ts")
        );
        assert!(!cwd.starts_with(&checkout));
        assert!(!cwd.starts_with(first.repo_path()));
        println!(
            "Workspace service v1 executor={:?} generation={:?} runtime={answer}",
            before.executor, before.generation
        );
        let second = store
            .transaction(
                first.sha(),
                &principal,
                "edit service",
                &[StoreEffect::Write {
                    path: "services/echo/main.ts".into(),
                    bytes: entry("v2").into_bytes(),
                }],
            )
            .unwrap();
        supervisor::note_config_commit(&orch, "p");
        let answer = tokio::time::timeout(std::time::Duration::from_secs(20), async {
            loop {
                if let Ok(answer) = supervisor::call(&orch, request()).await {
                    if answer["version"] == "v2" {
                        break answer;
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("a committed store change must reconcile the running service");
        let after = target.status(&orch.project_services.supervisor).unwrap();
        assert_eq!(answer["version"], "v2");
        assert_ne!(before.generation, after.generation);
        assert_ne!(before.source_hash, after.source_hash);
        assert_eq!(answer["source"], after.source_hash.clone().unwrap());
        assert_ne!(first.sha(), second.sha());
        println!(
            "Workspace service v2 executor={:?} generation={:?} runtime={answer}",
            after.executor, after.generation
        );
        cairn_fleet::project_services::boot::stop(&orch, &target, "smoke complete")
            .await
            .unwrap();
    }

    /// A service is always relayed, the colocated machine included, so the run
    /// bearer the supervisor composes into its environment is held by its
    /// executor and never reaches the process on macOS and Linux (tenet #1381).
    /// The bearer is planted as the supervisor composes it, and a canary for
    /// every other credential in this process's own environment, which the
    /// colocated executor's children inherit.
    #[cfg(unix)]
    #[tokio::test]
    async fn a_relayed_service_carries_no_callback_credential() {
        use cairn_common::auth::launch_canary;
        const BEARER: &str = "canary-service-run-bearer-6454";
        if !launch_canary::in_planted_child(
            module_path!(),
            "a_relayed_service_carries_no_callback_credential",
        ) {
            return;
        }
        if cairn_sandbox::skip_without_nested_sandbox(
            "a_relayed_service_carries_no_callback_credential",
        ) {
            return;
        }
        let socket = crate::fleet::service_placement_testing::tests::name_callback_socket();
        let (orch, _config) =
            crate::fleet::service_placement_testing::tests::attached_orchestrator().await;
        let package = cairn_fleet::project_services::declaration::package_from_files(
            "probe",
            vec![
                ("service.yaml".into(), b"name: Probe\n".to_vec()),
                (
                    "main.ts".into(),
                    b"console.error(JSON.stringify(process.env));\nawait new Promise(() => {});\n"
                        .to_vec(),
                ),
            ],
        )
        .unwrap();
        let spec = LaunchSpec {
            project_id: "p".into(),
            project_key: "cairn".into(),
            owner: ServiceOwner::Project,
            service: "probe".into(),
            generation: 1,
            declaration: package.declaration,
            files: package.files,
            env: vec![
                ("CAIRN_RUN_ID".into(), "run-probe".into()),
                ("CAIRN_MCP_SECRET".into(), BEARER.into()),
                ("CAIRN_SERVICE".into(), "probe".into()),
            ],
            native: None,
        };
        let host = LeaseHost::default();
        let mut process = host
            .launch(&orch, &spec)
            .await
            .expect("the service launches");
        let mut stderr = String::new();
        let env = loop {
            let event = tokio::time::timeout(Duration::from_secs(60), process.events.recv())
                .await
                .unwrap_or_else(|_| panic!("no environment within 60s; stderr: {stderr}"))
                .unwrap_or_else(|| panic!("events closed; stderr: {stderr}"));
            match event {
                HostEvent::Stderr(bytes) => {
                    stderr.push_str(&String::from_utf8_lossy(&bytes));
                    if let Some(line) = stderr.lines().find(|line| line.contains("CAIRN_SERVICE")) {
                        break line.to_owned();
                    }
                }
                HostEvent::Exited { code, detail, .. } => {
                    panic!("exited ({code:?}, {detail}); stderr: {stderr}")
                }
                _ => {}
            }
        };
        launch_canary::assert_no_credential("a relayed project service", &env, &[BEARER]);
        launch_canary::assert_names_socket("a relayed project service", &env, &socket);
        // What the executor applied, not only what was declared: the fence
        // marks every spawn it confines.
        assert!(
            env.contains("\"CAIRN_SANDBOXED\":\"1\""),
            "a project service runs fenced: {env}"
        );
        host.release("p", &ServiceOwner::Project, "probe").await;
    }

    /// A service that no executor routes is refused before anything starts,
    /// rather than launched with its bearer in its environment.
    #[tokio::test]
    async fn a_service_with_no_executor_route_is_refused_and_never_launched() {
        let config = tempfile::tempdir().unwrap();
        let db = cairn_core_base::storage::LocalDb::open_migrated_for_test(
            config.path().join("cairn.turso.db"),
        )
        .await
        .unwrap();
        let index = cairn_core_base::storage::SearchIndex::open_or_create(
            config.path().join("search-index.db"),
        )
        .unwrap();
        let orch = Orchestrator::builder(
            Arc::new(cairn_core_base::db::DbState::new(
                Arc::new(db),
                Arc::new(index),
            )),
            Arc::new(cairn_core_base::services::testing::TestServicesBuilder::new().build()),
            config.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .build();
        let mut spec = echo_spec();
        // Named, so the start does not wait for a colocated machine to attach.
        spec.declaration.executor = Some(cairn_common::executor_protocol::ExecutorSelector {
            name: Some("absent".into()),
            ..Default::default()
        });
        spec.env
            .push(("CAIRN_MCP_SECRET".into(), "a run bearer".into()));
        let refused = tokio::time::timeout(
            Duration::from_secs(120),
            LeaseHost::default().launch(&orch, &spec),
        )
        .await
        .expect("the start is answered");
        assert!(
            matches!(
                refused,
                Err(cairn_fleet::project_services::types::LaunchError::Unplaced(
                    _
                ))
            ),
            "a start with no route is refused as unplaced"
        );
        assert!(
            orch.fleet.resident_relays().is_empty(),
            "no relay was registered for a process that never started"
        );
    }

    /// The service protocol is scrubbed line by line. With a registered value
    /// that begins with a newline, a byte-stream pass withholds the `ready`
    /// frame's terminator and the service sends nothing more to release it.
    #[tokio::test]
    async fn a_service_answers_when_a_registered_secret_begins_with_a_newline() {
        use crate::security::{registry, SecretCategory, SecretId, SecretMaterial};
        let _guard = registry()
            .register(
                SecretId::new("service-test:leading-newline"),
                SecretCategory::CallbackCredential,
                "unit test",
                SecretMaterial::from_bytes(b"\nQ7m2Zx9-RedTeam-service"),
            )
            .expect("registerable");
        if cairn_sandbox::skip_without_nested_sandbox(
            "a_service_answers_when_a_registered_secret_begins_with_a_newline",
        ) {
            return;
        }
        let (orch, _config) =
            crate::fleet::service_placement_testing::tests::attached_orchestrator().await;
        let host = LeaseHost::default();
        let spec = echo_spec();
        let mut process = host
            .launch(&orch, &spec)
            .await
            .expect("the service launches");
        let mut stderr = String::new();
        let mut hello = serde_json::to_vec(&serde_json::json!({
            "type": "hello", "protocol": 1, "project": "cairn", "service": "echo", "source": "s-1"
        }))
        .unwrap();
        hello.push(b'\n');
        process.input.write(&hello).await.unwrap();
        let ready = next_stdout_frame(&mut process.events, &mut stderr).await;
        assert_eq!(ready["type"], "ready", "{ready}");
        host.release("p", &ServiceOwner::Project, "echo").await;
    }
}
