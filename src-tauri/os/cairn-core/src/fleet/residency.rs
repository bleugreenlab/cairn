use crate::orchestrator::Orchestrator;
use cairn_fleet::project_services::types::ResidentCallback;

pub(crate) fn resident_callback_audience(
    callback: &ResidentCallback,
) -> Result<cairn_common::security::LeaseAudience, String> {
    match callback {
        ResidentCallback::Direct { url } => crate::callback::run_bearer::audience_for_url(url),
        ResidentCallback::Relayed { executor_id } => {
            Ok(crate::callback::run_bearer::relay_audience(executor_id))
        }
    }
}

pub(crate) fn runner_callback_url(orch: &Orchestrator) -> String {
    format!("http://127.0.0.1:{}/api/mcp", orch.mcp_callback_port)
}

#[cfg(any(test, feature = "test-utils"))]
pub mod resident_callback_testing {
    use super::*;
    use crate::orchestrator::OrchestratorBuilder;
    use cairn_common::executor_protocol::{
        ExecutorAdvertisement, ExecutorCapabilities, ExecutorIdentity, ResidencyHolder,
        ResidentProcessCwdRoot, ResidentProcessIoMode, ResidentProcessSpec,
    };
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::SearchIndex;
    use cairn_fleet::handle::*;
    use cairn_fleet::residency::*;
    use std::sync::Arc;

    pub async fn orchestrator() -> Orchestrator {
        let db = cairn_core_base::storage::migrated_test_db("resident-callback.db").await;
        let root = tempfile::tempdir().unwrap().keep();
        let config_dir = root.join("config");
        std::fs::create_dir_all(&config_dir).unwrap();
        let search_index = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let db_state = Arc::new(DbState::new(Arc::new(db), search_index));
        OrchestratorBuilder::new(
            db_state,
            Arc::new(TestServicesBuilder::new().build()),
            config_dir,
            crate::surface_testing::surface_ports(),
        )
        .build()
    }

    pub fn attach(orch: &Orchestrator, executor_id: &str, colocated: bool) {
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        std::mem::forget(receiver);
        orch.fleet
            .attach_advertised_executor(
                cairn_fleet::enrollment::ExecutorHello::current(ExecutorAdvertisement {
                    identity: ExecutorIdentity {
                        device_id: format!("{executor_id}-device"),
                        executor_id: executor_id.into(),
                        display_name: executor_id.into(),
                    },
                    capabilities: ExecutorCapabilities {
                        cross_linux_targets: Vec::new(),
                        os: std::env::consts::OS.into(),
                        arch: std::env::consts::ARCH.into(),
                        logical_cores: 8,
                        concurrency_capacity: None,
                        toolchains: Vec::new(),
                        projects_served: Vec::new(),
                        disk_budget_bytes: None,
                        memory_budget_bytes: None,
                        sandbox: None,
                        toolchain_detection: None,
                        build_prerequisites: None,
                        containment: None,
                        page_call_programs: None,
                        github_credential: None,
                        publish_isolation: None,
                        windows_isolation: None,
                        machine_services: Vec::new(),
                        credential_floor_service_residents: false,
                        resident_output_end: false,
                        terminal_command_hold: false,
                        service_recovery: false,
                        service_bounds: None,
                        command_cgroups: None,
                        fence_unavailable: None,
                        isolated_bucket_projections: false,
                        memory_limited_cargo_jobs: false,
                        external_program_residents: false,
                        node: None,
                    },
                    current_load: 0,
                    observed_at_unix_ms: chrono::Utc::now().timestamp_millis() as u64,
                    liveness_observed_at_unix_ms: None,
                    facts_stale_refresh_blocked: None,
                    last_refresh: None,
                    node_scratches: Vec::new(),
                }),
                sender,
                colocated,
            )
            .unwrap();
    }

    pub fn holder() -> ResidencyHolder {
        ResidencyHolder::Job {
            job_id: "job-1".into(),
        }
    }

    pub fn secret(orch: &Orchestrator) -> String {
        orch.mcp_auth.get_secret_for_mcp().unwrap()
    }

    pub fn runner_env(orch: &Orchestrator) -> Vec<(String, String)> {
        vec![
            ("CAIRN_RUN_ID".into(), "r-1".into()),
            (CALLBACK_URL_ENV.into(), runner_callback_url(orch)),
            (MCP_SECRET_ENV.into(), secret(orch)),
        ]
    }

    pub fn spec(env: Vec<(String, String)>) -> ResidentProcessSpec {
        ResidentProcessSpec {
            secret_env: Default::default(),
            preview: None,
            stdout_framing: cairn_common::executor_protocol::ResidentStreamFraming::Bytes,
            runtime_packages: Vec::new(),
            program: "/bin/sh".into(),
            args: Vec::new(),
            launch_command: None,
            cwd: String::new(),
            cwd_root: ResidentProcessCwdRoot::Checkout,
            env,
            sandbox_mode: Default::default(),
            sandbox_policy: None,
            runtime_assets: Vec::new(),
            io: ResidentProcessIoMode::Pipe,
            node_scratch: None,
            relay: None,
        }
    }

    pub async fn seed_jobs(orch: &Orchestrator) {
        orch.db
            .local
            .execute_script(
                "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
                 INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at) VALUES('p','w','P','p','/tmp',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('thread-job','p','idle','s',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('node-job','p','idle','s2',1,1);
                 INSERT INTO jobs(id, project_id, status, current_session_id, created_at, updated_at) VALUES('fresh-job','p','idle','s3',1,1);
                 INSERT INTO runs(id, project_id, job_id, status, started_at, created_at, updated_at) VALUES('r-1','p','thread-job','exited',4000000000,4000000000,4000000000);
                 INSERT INTO runs(id, project_id, job_id, status, started_at, created_at, updated_at) VALUES('r-2','p','node-job','exited',4000000000,4000000000,4000000000);",
            )
            .await
            .unwrap();
    }

    pub fn relayed_call(
        orch: &Orchestrator,
        holder: &ResidencyHolder,
        key: &str,
        authority: cairn_fleet::resident_relay::RegisteredAuthority,
        claimed_run: Option<&str>,
    ) -> Result<cairn_common::protocol::CallbackRequest, String> {
        let placed = orch.fleet.residency_route_executor(holder);
        let routed = route_resident_callbacks_on(
            orch,
            placed.as_deref(),
            holder,
            key,
            authority,
            runner_env(orch),
        )
        .unwrap();
        let capability = routed
            .env
            .iter()
            .find(|(name, _)| name == MCP_SECRET_ENV)
            .map(|(_, value)| value.clone())
            .unwrap();
        let relay_id = routed.relay.relay_id;
        orch.fleet
            .resident_relays()
            .bind(&relay_id, "local", 1)
            .unwrap();
        let mut payload = serde_json::json!({ "paths": ["cairn:~/todos"] });
        cairn_common::protocol::stamp_callback_origin(&mut payload, "cli");
        let mut request = cairn_common::protocol::CallbackRequest {
            cwd: "/tmp".into(),
            run_id: claimed_run.map(str::to_string),
            tool: "read_batch".into(),
            payload,
            ..Default::default()
        };
        let authorization =
            cairn_common::executor_protocol::RelayAuthorization(format!("Bearer {capability}"));
        cairn_fleet::resident_relay::authorize_resident_relay(
            &mut orch.fleet.resident_relays(),
            orch,
            "local",
            1,
            &cairn_fleet::resident_relay::ResidentRelayCall {
                relay_id: &relay_id,
                holder,
                process_key: key,
                process_generation: 1,
                authorization: &authorization,
            },
            &mut request,
        )
        .map(|()| request)
    }
}

#[cfg(test)]
mod resident_callback_tests {
    use super::resident_callback_testing::*;
    use super::*;
    use cairn_common::executor_protocol::{
        ResidencyFence, ResidencyHolder, ResidentProcessSpec, ScratchSyncEstimate,
    };
    use cairn_fleet::residency::*;

    #[tokio::test]
    async fn an_unplaced_resident_with_no_executor_is_refused() {
        let orch = orchestrator().await;
        route_resident_callbacks_on(
            &orch,
            None,
            &holder(),
            "shell",
            cairn_fleet::resident_relay::RegisteredAuthority::Run {
                run_id: Some("r-1".into()),
            },
            runner_env(&orch),
        )
        .err()
        .expect("no relay, no start");
    }

    fn workflow_env(
        orch: &Orchestrator,
        placed: Option<&str>,
    ) -> Result<RoutedResidentEnv, String> {
        crate::backends::workflow::workflow_runtime_env(
            orch,
            &ResidencyHolder::Workflow {
                run_id: "wf-1".into(),
            },
            placed,
            "wf-1",
            "{}".into(),
            "return".into(),
        )
    }

    #[tokio::test]
    async fn a_workflow_is_relayed_without_the_runners_credentials_wherever_it_is_placed() {
        let orch = orchestrator().await;
        attach(&orch, "local", true);
        attach(&orch, "machine-b", false);
        for placed in [Some("machine-b"), None] {
            let routed = workflow_env(&orch, placed).unwrap();
            refuse_runner_credentials(&orch, &routed.env).unwrap();
            let process = ResidentProcessSpec {
                relay: Some(routed.relay.clone()),
                ..spec(routed.env.clone())
            };
            refuse_runner_secret_in_start(&process, Some(&secret(&orch))).unwrap();
            let names: Vec<&str> = routed.env.iter().map(|(name, _)| name.as_str()).collect();
            assert!(
                !names.contains(&CALLBACK_URL_ENV),
                "placed on {placed:?}: {names:?}"
            );
            assert!(
                !names.contains(&"CAIRN_HOME"),
                "placed on {placed:?}: {names:?}"
            );
            for kept in [
                ("CAIRN_RUN_ID", "wf-1"),
                ("CAIRN_WORKFLOW_ARGS", "{}"),
                ("CAIRN_WORKFLOW_OUTPUT", "return"),
            ] {
                assert!(
                    routed
                        .env
                        .contains(&(kept.0.to_string(), kept.1.to_string())),
                    "placed on {placed:?}: {names:?}"
                );
            }
            let capability = routed
                .env
                .iter()
                .find(|(name, _)| name == MCP_SECRET_ENV)
                .map(|(_, value)| value.clone())
                .expect("a capability of its own");
            assert_ne!(capability, secret(&orch));
        }
    }

    #[tokio::test]
    async fn rolling_back_a_relayed_start_revokes_its_relay() {
        let orch = orchestrator().await;
        let holder = ResidencyHolder::Workflow {
            run_id: "wf-1".into(),
        };
        workflow_env(&orch, Some("machine-away")).unwrap();
        assert_eq!(orch.fleet.resident_relays().len(), 1);
        let fence = ResidencyFence {
            holder,
            incarnation_id: "inc".into(),
            cell_epoch: 1,
        };
        rollback(&orch, &fence, "wf-1").await;
        assert_eq!(orch.fleet.resident_relays().len(), 0);
    }

    #[tokio::test]
    async fn an_environment_for_another_machine_is_refused_with_the_runners_credentials() {
        let orch = orchestrator().await;
        let with_secret = vec![("SOMETHING_ELSE".to_string(), secret(&orch))];
        assert!(refuse_runner_credentials(&orch, &with_secret)
            .unwrap_err()
            .contains("`SOMETHING_ELSE`"));
        let with_url = vec![("OTHER_URL".to_string(), runner_callback_url(&orch))];
        assert!(refuse_runner_credentials(&orch, &with_url).is_err());
        let clean = vec![("CAIRN_RUN_ID".to_string(), "r-1".to_string())];
        assert!(refuse_runner_credentials(&orch, &clean).is_ok());
    }

    #[tokio::test]
    async fn only_a_thread_owned_jobs_home_is_priced_toward_its_natural_machines() {
        let orch = orchestrator().await;
        let db = cairn_core_base::storage::migrated_test_db("home-prices-by-owner.db").await;
        db.execute_script(
            "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('p','default','P','prj','/tmp/p',1,1);
             INSERT INTO issues(id, project_id, number, title, status, attention, created_at, updated_at)
               VALUES ('i-issue','p',1,'An ordinary issue','active','none',1,1);
             INSERT INTO threads(id, project_id, name, status, attention, created_at, updated_at)
               VALUES ('t-thread','p','topic','active','none',1,1);
             INSERT INTO executions(id, issue_id, project_id, recipe_id, status, started_at, seq)
               VALUES ('e-issue','i-issue','p','build','running',1,1);
             INSERT INTO jobs(id, execution_id, issue_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-issue','e-issue','i-issue','p','running','builder','builder',1,1);
             INSERT INTO jobs(id, thread_id, project_id, status, uri_segment, node_name, created_at, updated_at)
               VALUES ('j-thread','t-thread','p','running','thread','thread',1,1);",
        )
        .await
        .unwrap();
        let job = |job_id: &str| ResidencyHolder::Job {
            job_id: job_id.into(),
        };
        let warmth = ScratchSyncEstimate {
            holder_executor_id: None,
            per_executor_ms: Default::default(),
            uncovered_ms: 5,
        };

        let thread = job_home_prices(
            &orch,
            &db,
            &job("j-thread"),
            "j-thread",
            Some(warmth.clone()),
        )
        .await;
        assert_eq!(
            thread.home_affinity.map(|affinity| affinity.runner_os),
            Some(std::env::consts::OS.to_string())
        );
        assert_eq!(thread.scratch_sync.as_ref(), Some(&warmth));

        let issue =
            job_home_prices(&orch, &db, &job("j-issue"), "j-issue", Some(warmth.clone())).await;
        assert_eq!(
            issue.home_affinity, None,
            "branch work keeps spreading (tenet 1257)"
        );
        assert_eq!(
            issue.scratch_sync.as_ref(),
            Some(&warmth),
            "warmth is priced for every job's fresh home"
        );
    }

    #[test]
    fn a_start_carrying_the_secret_is_refused_where_it_leaves() {
        let carrying = spec(vec![(MCP_SECRET_ENV.into(), "machine-secret".into())]);
        assert!(
            refuse_runner_secret_in_start(&carrying, Some("machine-secret"))
                .unwrap_err()
                .contains("`CAIRN_MCP_SECRET`")
        );
        assert!(refuse_runner_secret_in_start(&carrying, None).is_ok());
    }
}
