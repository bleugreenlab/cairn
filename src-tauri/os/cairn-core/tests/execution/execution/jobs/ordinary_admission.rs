use cairn_core::execution::jobs::ordinary_admission::{
    admission_drifted, apply_prepared_identity_metadata, enqueue_or_start, host_offline,
    pin_shared_slot, private_lease_owner, promote_private_lane_blocking, readmit,
    recover_on_startup, start_leased_for_test, start_leased_inner, terminalize_failed_start,
    OrdinaryLease, SharedSlot, BLOCKED_CORRECTION_REFUSAL, LAUNCH_SUPERSEDED_EXIT_REASON,
    MAX_POOL_REPLACEMENTS, OWNER, STALE_CORRECTION_REFUSAL,
};
use cairn_core::execution::jobs::private_lane::WORKSPACE;
use cairn_core::execution::jobs::{run_db, PreparedJob};
use cairn_core::internal::orchestrator::Orchestrator;
use cairn_db::storage::message_replacements::CorrectionOwnership;

fn start_leased(
    orch: &Orchestrator,
    lease: OrdinaryLease,
    snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
) -> Result<bool, String> {
    let OrdinaryLease::Private(lease) = lease;
    start_leased_for_test(orch, lease, snapshot, None)
}

mod drift_tests {
    use super::admission_drifted;
    use cairn_core::internal::backends::OrdinaryPlacement;

    fn leased(key: Option<&str>) -> cairn_core_base::storage::AdmissionRequest {
        cairn_core_base::storage::AdmissionRequest {
            request_id: "r".into(),
            workspace_key: "w".into(),
            resource_lane: "codex-session-process".into(),
            launch_key: "ordinary:run".into(),
            resource_claim: cairn_core_base::storage::RuntimeResourceClaim {
                resident_process_units: 1,
                server_instance_key: key.map(str::to_string),
                logical_stream_units: 1,
                estimated_memory_bytes: None,
                requires_network: false,
            },
            urgent: false,
            enqueue_seq: 1,
            state: "leased".into(),
            lease_owner: None,
            lease_generation: 1,
            lease_expires_at: None,
            failure_detail: None,
            created_at: 1,
            updated_at: 1,
        }
    }

    fn now(key: Option<&str>) -> OrdinaryPlacement {
        OrdinaryPlacement {
            server_instance_key: key.map(str::to_string),
            pool_ineligible_reason: key.is_none().then_some("no_lineage_socket"),
        }
    }

    #[test]
    fn only_exactly_what_was_admitted_starts() {
        let pool = std::sync::Arc::new(
            cairn_core::internal::backends::codex::pool::CodexAppServerPool::default(),
        );
        let slot = pool.reserve_slot(&"codex:a@codex-2".to_string());
        let pinned = slot.concrete_key();
        assert!(!admission_drifted(&leased(None), None, &now(None)));
        assert!(!admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-2"))
        ));
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-3"))
        ));
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(None)
        ));
        assert!(admission_drifted(
            &leased(None),
            None,
            &now(Some("codex:a@codex-2"))
        ));
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            None,
            &now(Some("codex:a@codex-2"))
        ));
        pool.retire_versions_except("3");
        drop(pool);
        assert!(admission_drifted(
            &leased(Some(&pinned)),
            Some(&slot),
            &now(Some("codex:a@codex-2"))
        ));
    }
}

pub(super) mod tests {
    mod http_unanswered;

    use super::apply_prepared_identity_metadata;
    use cairn_core::internal::agent_process::process::ProcessAdmissionClaim;

    #[tokio::test(flavor = "current_thread")]
    async fn queued_watchdog_successor_completes_only_after_capacity_promotes_it_once() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-queued-watchdog-successor.db").await;
        set_ceiling(&orch, 4);
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db.local.execute_script(
            "UPDATE runtime_admission_requests
                SET state='queued', lease_owner=NULL, lease_expires_at=NULL
              WHERE request_id='req';
             INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES(
                'blocker','private-runtime','lane','ordinary:blocker',
                '{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,
                2,'active','ordinary-session-promoter',1,9999999999,1,1
             );
             INSERT INTO runtime_admission_requests(
                request_id,workspace_key,resource_lane,launch_key,claim_json,priority,
                enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at
             ) VALUES
                ('blocker-2','private-runtime','lane','ordinary:blocker-2','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,3,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('blocker-3','private-runtime','lane','ordinary:blocker-3','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,4,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('blocker-4','private-runtime','lane','ordinary:blocker-4','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,5,'active','ordinary-session-promoter',1,9999999999,1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('predecessor-session','j','claude','open',2,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at)
               VALUES('predecessor','p','i','j','predecessor-session','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('predecessor-turn','predecessor-session','predecessor','j',1,'running','initial',1,1);",
        ).await.unwrap();
        let identity = cairn_core::runs::watchdog_ledger::WatchdogIdentity {
            run_id: "predecessor".into(),
            session_id: "predecessor-session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation".into(),
        };
        cairn_core::runs::watchdog_ledger::arm_watchdog(
            &orch.db.local,
            cairn_core::runs::watchdog_ledger::NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot".into(),
                phase: cairn_core::runs::watchdog_ledger::WatchdogPhase::ProviderProgress,
                phase_deadline_at: 2,
                now: 1,
            },
            "provider silence".into(),
        )
        .await
        .unwrap();
        assert!(cairn_core::runs::watchdog_ledger::claim_watchdog_recovery(
            &orch.db.local,
            &identity,
            3,
        )
        .await
        .unwrap());
        assert!(
            cairn_core::runs::watchdog_ledger::record_pending_recovery_successor(
                &orch.db.local,
                &identity,
                3,
                "cold",
                "t",
            )
            .await
            .unwrap()
        );

        promote_and_settle(&orch);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        let lease = cairn_core::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            cairn_core::runs::watchdog_ledger::WatchdogLeaseState::RecoveryClaimed
        );
        assert_eq!(lease.successor_run_id.as_deref(), Some("cold"));
        assert_eq!(lease.successor_turn_id.as_deref(), Some("t"));
        assert_eq!(lease.terminal_reason, None);
        assert_eq!(
            cairn_core::runs::watchdog_ledger::list_watchdog_lifecycle(&orch.db.local, &identity)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.kind
                    == cairn_core::runs::watchdog_ledger::WatchdogLifecycleKind::SuccessorStarted)
                .count(),
            0,
        );

        assert!(cairn_core_base::storage::finish_admission_by_launch_key(
            &orch.db.local,
            "private-runtime",
            "ordinary:blocker",
            "ordinary-session-promoter",
            1,
            "released",
            None,
            chrono::Utc::now().timestamp(),
        )
        .await
        .unwrap());
        promote_and_settle(&orch);
        promote_and_settle(&orch);

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
        assert_eq!(
            orch.process_state.get_current_turn_id("cold").as_deref(),
            Some("t")
        );
        let lease = cairn_core::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            cairn_core::runs::watchdog_ledger::WatchdogLeaseState::Terminalized
        );
        assert_eq!(
            lease.terminal_reason.as_deref(),
            Some("provider_silence_recovery")
        );
        assert_eq!(lease.successor_run_id.as_deref(), Some("cold"));
        assert_eq!(lease.successor_turn_id.as_deref(), Some("t"));
        assert_eq!(
            cairn_core::runs::watchdog_ledger::list_watchdog_lifecycle(&orch.db.local, &identity)
                .await
                .unwrap()
                .into_iter()
                .filter(|event| event.kind
                    == cairn_core::runs::watchdog_ledger::WatchdogLifecycleKind::SuccessorStarted)
                .count(),
            1,
        );
    }

    use super::run_db;
    use cairn_core::internal::backends::{AgentBackend, SessionConfig};
    use cairn_core::internal::orchestrator::Orchestrator;
    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::{RowExt, SearchIndex};
    use cairn_models::types::catalog::DiscoveredModel;
    use std::io::Write;
    use std::sync::{Arc, Mutex};

    struct CountingBackend(Arc<std::sync::atomic::AtomicUsize>);

    impl AgentBackend for CountingBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let run_id = config.run_id;
            orch.process_state
                .register_process(
                    run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some("s"),
                        Some("j"),
                    ),
                )
                .map_err(|error| error.to_string())?;
            orch.process_state.begin_turn(&run_id, "t");
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    use cairn_models::interface::session::InputAuthor;

    #[derive(Default)]
    struct RecordingOpening(Arc<Mutex<Option<(InputAuthor, String)>>>);

    impl AgentBackend for RecordingOpening {
        fn name(&self) -> &str {
            "Recording opening"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            let opening = (
                config.opening_author,
                config
                    .opening_author
                    .labelled(&config.message_content)
                    .text
                    .clone(),
            );
            assert!(self.0.lock().unwrap().replace(opening).is_none());
            CountingBackend(Arc::default()).start_session(config, orch, admitted)
        }
    }

    fn issue_creation_pair(remote: bool) -> (String, String) {
        use cairn_common::identity::*;
        use cairn_common::requests::DESKTOP_OPERATOR_CREDENTIAL_REF;
        use cairn_core_base::issues::authorship::{encode_issue_authorship, IssueAuthorship};

        let principal = PrincipalRef::Machine {
            device_id: "device".into(),
        };
        let (transport, address, verification) = if remote {
            (
                AppearanceTransport::RemoteClient,
                Address::Device {
                    enrollment_id: "enrolled-device".into(),
                },
                VerificationRecord::enrolled_device_credential(
                    "enrolled-device".into(),
                    "1".into(),
                    CredentialRef::new("remote-client:enrolled-device").unwrap(),
                    KeyBackingEvidence::new(KeyBacking::OsBacked, KeyBacking::OsBacked),
                    1,
                )
                .unwrap(),
            )
        } else {
            (
                AppearanceTransport::AuthenticatedDesktop,
                Address::Desktop {
                    device_id: "device".into(),
                },
                VerificationRecord::new(
                    VerificationMethod::DesktopCredential,
                    VerificationStatus::Verified,
                    None,
                    None,
                    None,
                    Some(CredentialRef::new(DESKTOP_OPERATOR_CREDENTIAL_REF).unwrap()),
                    VerificationStrength::new("local_shared_secret").unwrap(),
                    1,
                    Vec::new(),
                )
                .unwrap(),
            )
        };
        let evidence = AppearanceEvidence::new(transport, address, verification, 1, None).unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        encode_issue_authorship(&IssueAuthorship::new(principal, appearance).unwrap()).unwrap()
    }

    fn peer_creation_pair(node: &str) -> (String, String) {
        use cairn_common::identity::*;
        use cairn_core_base::issues::authorship::{encode_issue_authorship, IssueAuthorship};

        let principal = PrincipalRef::Agent {
            node: node.into(),
            run_id: Some("peer-run".into()),
        };
        let verification = VerificationRecord::new(
            VerificationMethod::NodeSession,
            VerificationStatus::Verified,
            None,
            None,
            Some("session".into()),
            None,
            VerificationStrength::new("session-bound").unwrap(),
            1,
            Vec::new(),
        )
        .unwrap();
        let evidence = AppearanceEvidence::new(
            AppearanceTransport::ResourcePatch,
            Address::Resource { node: node.into() },
            verification,
            1,
            None,
        )
        .unwrap();
        let appearance =
            AppearanceSnapshot::new(principal.clone(), evidence, vec![], None).unwrap();
        encode_issue_authorship(&IssueAuthorship::new(principal, appearance).unwrap()).unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_leased_issue_launch_keeps_the_composed_opening_author_after_reload() {
        use cairn_core::execution::jobs::lifecycle::compose_launch_inputs;
        use cairn_core_base::storage::{
            get_prepared_ordinary_launch, persist_prepared_ordinary_launch, LaunchOrigin,
        };
        use cairn_models::interface::session::RELAYED_LABEL;

        let (desktop, desktop_appearance) = issue_creation_pair(false);
        let (remote, remote_appearance) = issue_creation_pair(true);
        let (cairn, cairn_appearance) =
            cairn_core_base::issues::authorship::encode_issue_authorship(
                &cairn_core_base::issues::authorship::installation_machine_authorship("device", 1)
                    .unwrap(),
            )
            .unwrap();
        let (agent, agent_appearance) = peer_creation_pair("cairn://p/p/1/1/builder");
        let (thread, thread_appearance) = peer_creation_pair("cairn://p/p/t/identity");
        let (service, service_appearance) =
            peer_creation_pair("cairn://p/p/t/identity/services/monitor");
        let cases = [
            (
                "desktop",
                Some(desktop.as_str()),
                Some(desktop_appearance.as_str()),
                1_i64,
                InputAuthor::Operator,
            ),
            (
                "desktop-with-plan",
                Some(desktop.as_str()),
                Some(desktop_appearance.as_str()),
                1,
                InputAuthor::Cairn,
            ),
            (
                "remote",
                Some(remote.as_str()),
                Some(remote_appearance.as_str()),
                1,
                InputAuthor::Operator,
            ),
            (
                "historical",
                Some(desktop.as_str()),
                Some(desktop_appearance.as_str()),
                0,
                InputAuthor::Cairn,
            ),
            (
                "installation",
                Some(cairn.as_str()),
                Some(cairn_appearance.as_str()),
                1,
                InputAuthor::Cairn,
            ),
            (
                "agent",
                Some(agent.as_str()),
                Some(agent_appearance.as_str()),
                0,
                InputAuthor::Cairn,
            ),
            (
                "thread",
                Some(thread.as_str()),
                Some(thread_appearance.as_str()),
                0,
                InputAuthor::Cairn,
            ),
            (
                "service",
                Some(service.as_str()),
                Some(service_appearance.as_str()),
                0,
                InputAuthor::Cairn,
            ),
            ("missing", None, None, 1, InputAuthor::Cairn),
            (
                "malformed",
                Some("{}"),
                Some(desktop_appearance.as_str()),
                1,
                InputAuthor::Cairn,
            ),
        ];
        const BODY: &str = "Repair the export's missing footer.";
        for (case, principal, appearance, opening, expected) in cases {
            let (orch, request, mut snapshot) = lifecycle_fixture_with_issue(
                &format!("ordinary-issue-opening-{case}.db"),
                None,
                Some(cairn_core::internal::orchestrator::provider_test_key_store()),
                TestServicesBuilder::new(),
                ("Export footer", Some(BODY), principal, appearance, opening),
            )
            .await;
            seed_builder_execution_snapshot(&orch).await;
            orch.db.local.execute_script(
                r#"UPDATE executions SET snapshot=json_insert(snapshot,
                    '$.recipe.nodes[#]', json('{"id":"trigger","nodeType":"trigger","name":"Issue","position":{"x":0.0,"y":0.0}}'),
                    '$.recipe.edges[#]', json('{"id":"assignment","edgeType":"context","sourceNodeId":"trigger","sourceHandle":"context-out","targetNodeId":"builder","targetHandle":"context-in"}'))
                   WHERE id='e';
                   UPDATE turns SET start_reason='initial' WHERE id='t';"#,
            ).await.unwrap();
            if case == "desktop-with-plan" {
                orch.db.local.execute_script(
                    r#"UPDATE executions SET snapshot=json_insert(snapshot,
                        '$.recipe.nodes[#]', json('{"id":"planner","nodeType":"agent","name":"Planner","position":{"x":0.0,"y":1.0}}'),
                        '$.recipe.edges[#]', json('{"id":"plan-input","edgeType":"context","sourceNodeId":"planner","sourceHandle":"plan","targetNodeId":"builder","targetHandle":"context-in"}'))
                       WHERE id='e';
                       INSERT INTO jobs(id, execution_id, recipe_node_id, project_id, issue_id, status, uri_segment, node_name, created_at, updated_at)
                         VALUES('jp','e','planner','p','i','complete','planner','Planner',1,1);
                       INSERT INTO artifacts(id, job_id, artifact_type, confirmed, data, version, output_name, created_at, updated_at)
                         VALUES('a-plan','jp','plan',1,'{"content":"Inspect the generated footer first."}',1,'plan',1,1);"#,
                ).await.unwrap();
            }
            let inputs = compose_launch_inputs(orch.db.local.clone(), "j".into(), None)
                .await
                .unwrap();
            let initial_input_is_operator = inputs.initial_input_is_operator;
            snapshot.prompt = inputs.prompt;
            snapshot.initial_input_is_operator = initial_input_is_operator;
            snapshot.reason = cairn_core::models::TurnStartReason::Initial;
            snapshot.origin = LaunchOrigin::Operator;
            persist_prepared_ordinary_launch(&orch.db.local, snapshot)
                .await
                .unwrap();
            let reloaded = get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();

            let recording = RecordingOpening::default();
            let capture = recording.0.clone();
            let _backend =
                cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                    &orch,
                    move || Box::new(RecordingOpening(capture.clone())),
                );
            assert!(
                super::start_leased(&orch, super::OrdinaryLease::Private(request), reloaded)
                    .unwrap()
            );
            let (author, text) = recording.0.lock().unwrap().take().unwrap();
            assert_eq!(author, expected, "{case}");
            assert_eq!(
                text.contains(RELAYED_LABEL),
                expected == InputAuthor::Cairn,
                "{case}"
            );
            assert!(
                text.contains("Export footer") && text.contains(BODY),
                "{case}: {text}"
            );
            if case == "desktop-with-plan" {
                assert!(
                    text.contains("Inspect the generated footer first."),
                    "{text}"
                );
            }
            if case == "agent" {
                assert!(text.contains("Your assigned issue:"), "{text}");
                eprintln!("Relayed issue opening:\n{text}");
            }
        }
    }

    pub(in super::super) async fn record_immediate_opening(
        is_operator: bool,
    ) -> (InputAuthor, String) {
        let (orch, _, _) = lifecycle_fixture(&format!("immediate-opening-{is_operator}.db")).await;
        orch.db.local.execute_script(
            "DELETE FROM runtime_admission_requests WHERE request_id='req';
             UPDATE jobs SET execution_id=NULL, recipe_node_id=NULL, current_turn_id='t' WHERE id='j';
             UPDATE sessions SET backend='openrouter' WHERE id='s';
             UPDATE turns SET start_reason='initial' WHERE id='t';",
        ).await.unwrap();
        let mut prepared = stateless_prepared(&orch);
        prepared.execution_id = None;
        prepared.start_reason = cairn_core::models::TurnStartReason::Initial;
        prepared.initial_input_is_operator = is_operator;
        prepared.prompt = "Repair the export's missing footer.".into();
        let recording = RecordingOpening::default();
        let capture = recording.0.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(RecordingOpening(capture.clone())),
            );
        assert!(
            cairn_core::execution::jobs::start_prepared_job_session(&orch, prepared, None).unwrap()
        );
        let opening = recording.0.lock().unwrap().take().unwrap();
        opening
    }

    struct StartedReader {
        provider: crossbeam_channel::Sender<serde_json::Value>,
        reader: std::thread::JoinHandle<()>,
        markers_before_session_start_returned: i64,
    }

    struct ProviderFirstBackend(Arc<Mutex<Vec<StartedReader>>>);

    impl AgentBackend for ProviderFirstBackend {
        fn name(&self) -> &str {
            "Codex"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id;
            let session_id = config.session_start.session_id().to_string();
            let db = orch.db.local.clone();
            let job_id = run_db({
                let db = db.clone();
                let run_id = run_id.clone();
                async move {
                    db.query_opt_text("SELECT job_id FROM runs WHERE id = ?1", (run_id,))
                        .await
                        .map_err(|error| error.to_string())
                }
            })?
            .ok_or("the launch's run has no job")?;
            orch.process_state
                .register_process(
                    run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some(&session_id),
                        Some(&job_id),
                    ),
                )
                .map_err(|error| error.to_string())?;

            let (provider, notifications) = crossbeam_channel::unbounded();
            let reader = {
                let orch = orch.clone();
                let run_id = run_id.clone();
                let db = db.clone();
                std::thread::spawn(move || {
                    cairn_core::internal::backends::codex::CodexBackend::reader_thread_app_server(
                        &orch,
                        &orch.services.emitter,
                        &run_id,
                        Some(session_id),
                        notifications,
                        Arc::new(
                            cairn_models::codex::app_server::AppServerClient::for_test_scripted(
                                vec![],
                                Arc::new(Mutex::new(Vec::new())),
                            ),
                        ),
                        Arc::new(Mutex::new(None)),
                        None,
                        "codex".into(),
                        db,
                        None,
                    )
                })
            };
            provider
                .send(serde_json::json!({
                    "method": "turn/started",
                    "params": {"turn": {"id": format!("provider-{run_id}")}},
                }))
                .map_err(|error| error.to_string())?;
            let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
            while !provider.is_empty() && std::time::Instant::now() < deadline {
                std::thread::sleep(std::time::Duration::from_millis(5));
            }
            std::thread::sleep(std::time::Duration::from_millis(100));
            let markers = run_db(async move {
                db.query_opt_i64(
                    "SELECT COUNT(*) FROM events WHERE run_id = ?1 AND event_type = 'system:codex_goal_turn_started'",
                    (run_id,),
                )
                .await
                .map_err(|error| error.to_string())
            })?
            .unwrap_or_default();
            self.0.lock().unwrap().push(StartedReader {
                provider,
                reader,
                markers_before_session_start_returned: markers,
            });
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    async fn queue_review_launch(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
    ) {
        let prompt = "The create-pr artifact you are reviewing follows. Review this change.";
        orch.db.local.execute_script(format!("\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,agent_config_id,parent_job_id,status,current_session_id,created_at,updated_at) VALUES('j{n}','e','review{n}','i','p','Review','review{n}','pr-review','j','running','s{n}',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s{n}','j{n}','codex','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('r{n}','p','i','j{n}','s{n}','starting','fresh',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t{n}','s{n}','r{n}','j{n}',1,'pending','initial',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev{n}','r{n}','t{n}',1,'user:launch','{{\"eventType\":\"user:launch\",\"content\":\"{prompt}\",\"isError\":false}}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req{n}','private-runtime','lane','ordinary:r{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{n},'queued',NULL,0,NULL,1,1);"
        )).await.unwrap();
        let mut launch = template.clone();
        launch.request_id = format!("req{n}");
        launch.job_id = format!("j{n}");
        launch.run_id = format!("r{n}");
        launch.session_id = format!("s{n}");
        launch.turn_id = format!("t{n}");
        launch.prompt = prompt.to_string();
        launch.model = "gpt-5.6-sol".to_string();
        launch.reason = cairn_core::models::TurnStartReason::Initial;
        launch.session_start = cairn_core_base::storage::PreparedSessionStart::New {
            session_id: format!("s{n}"),
        };
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, launch)
            .await
            .unwrap();
    }

    async fn assert_first_provider_turn_bound(orch: &Orchestrator, n: u32) {
        for (sql, expected) in [
            (
                format!(
                    "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"
                ),
                "1".to_string(),
            ),
            (
                format!(
                    "SELECT turn_id FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"
                ),
                format!("t{n}"),
            ),
            (
                format!(
                    "SELECT json_extract(data,'$.raw.providerTurnId') FROM events WHERE run_id='r{n}' AND event_type='system:codex_goal_turn_started'"
                ),
                format!("provider-r{n}"),
            ),
            (
                format!("SELECT state FROM turns WHERE id='t{n}'"),
                "running".to_string(),
            ),
            (
                format!("SELECT run_id FROM turns WHERE id='t{n}'"),
                format!("r{n}"),
            ),
            (
                format!("SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id='j{n}'"),
                "1".to_string(),
            ),
            (
                format!("SELECT current_turn_id FROM jobs WHERE id='j{n}'"),
                format!("t{n}"),
            ),
            (
                format!("SELECT COALESCE(exit_reason,'none') FROM runs WHERE id='r{n}'"),
                "none".to_string(),
            ),
            (
                format!(
                    "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r{n}' AND event_type='system:error'"
                ),
                "0".to_string(),
            ),
        ] {
            assert_eq!(text(orch, &sql).await, expected, "{sql}");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_providers_first_turn_binds_to_the_launch_turn_on_consecutive_fresh_launches() {
        let (orch, _, template) = lifecycle_fixture("ordinary-codex-provider-first.db").await;
        set_ceiling(&orch, 4);
        let readers = Arc::new(Mutex::new(Vec::new()));
        let started = readers.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(ProviderFirstBackend(started.clone())),
            );
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();

        for n in [2, 3] {
            queue_review_launch(&orch, &template, n).await;
            promote_until_started(&orch, &format!("r{n}")).await;
            let StartedReader {
                provider,
                reader,
                markers_before_session_start_returned,
            } = readers
                .lock()
                .unwrap()
                .pop()
                .expect("the launch started its reader");
            assert_eq!(
                markers_before_session_start_returned, 0,
                "launch {n}: the reader must not admit the turn before it is published"
            );
            drop(provider);
            reader.join().unwrap();
            assert_first_provider_turn_bound(&orch, n).await;
        }
        assert_first_provider_turn_bound(&orch, 2).await;
    }

    struct RegisterThenFailBackend {
        reason: &'static str,
        receipt_reads: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl AgentBackend for RegisterThenFailBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            orch.process_state
                .register_process(
                    config.run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some("s"),
                        Some("j"),
                    ),
                )
                .map_err(|error| error.to_string())?;
            orch.start_attempts.delivering_input(&config.run_id);
            use cairn_models::interface::session::SessionControl as _;
            let mut control = super::super::lifecycle::testing::RefusingControl {
                failed_send_author: None,
                open_error: self.reason,
                next_send_error: None,
                delivered: Arc::default(),
                receipt_reads: self.receipt_reads.clone(),
                author: config.opening_author,
            };
            control.open_turn(&config.message_content, config.opening_author)?;
            let _ = control.delivery_receipt();
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    struct OnPreparedTurnPublication {
        callback: Mutex<Option<Box<dyn FnOnce() + Send>>>,
        launch_lock: Arc<Mutex<()>>,
        injected: Arc<std::sync::atomic::AtomicBool>,
        diagnostics: Arc<std::sync::atomic::AtomicUsize>,
        projections: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl cairn_core_base::services::EventEmitter for OnPreparedTurnPublication {
        fn emit(&self, event: &str, payload: serde_json::Value) -> Result<(), String> {
            if event == "db-change" && payload["table"] == "turns" && payload["turnId"] == "t" {
                let callback = self.callback.lock().unwrap().take();
                if let Some(callback) = callback {
                    callback();
                }
            }
            if event == "db-change" && self.injected.load(std::sync::atomic::Ordering::SeqCst) {
                let counter = match payload["table"].as_str() {
                    Some("events") => Some(&self.diagnostics),
                    Some("jobs") => Some(&self.projections),
                    _ => None,
                };
                if let Some(counter) = counter {
                    assert!(
                        self.launch_lock.try_lock().is_ok(),
                        "failure publication retained launch authority: {payload}"
                    );
                    counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                }
            }
            Ok(())
        }

        fn emit_empty(&self, event: &str) -> Result<(), String> {
            self.emit(event, serde_json::Value::Null)
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn post_registration_start_failure_stops_the_process_and_releases_its_claim_once() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-post-registration-failure.db").await;
        let reason = "open turn failed after registration";
        let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            RegisterThenFailBackend {
                reason,
                receipt_reads: receipt_reads.clone(),
            },
        ));

        let error = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
            .unwrap_err();
        assert_eq!(error, reason);
        super::super::lifecycle::testing::assert_exact_delivery_refusal(&orch, "cold", "t", reason)
            .await;
        assert_eq!(started(&receipt_reads), 0);
        assert_eq!(
            text(&orch, "SELECT json_extract(detail_json, '$.reason') FROM operator_notifications WHERE kind='agent_failed' AND source_id='t'").await,
            reason,
        );

        assert!(
            orch.process_state.find_process_by_session("s").is_none(),
            "a dedicated process must not outlive the release of its claim"
        );
        assert!(orch.process_state.admission_claim("cold").is_none());
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "released");
        assert_eq!(request.lease_generation, 1);
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "crashed"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "failed"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM turns WHERE job_id='j'"
            )
            .await,
            "1"
        );

        for (replacement, provider_hold) in [(false, false), (true, false), (false, true)] {
            let (mut orch, request, snapshot) = lifecycle_fixture(&format!(
                "ordinary-cold-attach-replacement-{replacement}-hold-{provider_hold}.db"
            ))
            .await;
            if provider_hold {
                seed_builder_execution_snapshot(&orch).await;
                orch.db.local.execute_script(
                    "INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,yield_reason,created_at,updated_at)
                       VALUES('held','s','cold','j',0,'yielded','initial','provider_limit',0,0);
                     UPDATE turns SET start_reason='wait_resolved',predecessor_id='held' WHERE id='t';
                     UPDATE jobs SET current_turn_id='t' WHERE id='j';
                     INSERT INTO provider_limit_holds(id,job_id,run_id,turn_id,backend,boundary_source,kind,state,created_at,updated_at)
                       VALUES('hold','j','cold','held','claude','result_text','yield','resolved',1,1);",
                ).await.unwrap();
            }
            brief(&orch, "cold", "t", "j").await;
            let fired = Arc::new(std::sync::atomic::AtomicBool::new(false));
            let injected = fired.clone();
            let callback_orch = orch.clone();
            let diagnostics = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let projections = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            orch.services = Arc::new(TestServicesBuilder::new().with_emitter(
                OnPreparedTurnPublication {
                    launch_lock: orch.job_launch_lock("j"),
                    injected: fired.clone(),
                    diagnostics: diagnostics.clone(),
                    projections: projections.clone(),
                    callback: Mutex::new(Some(Box::new(move || {
                    let db = callback_orch.db.local.clone();
                    assert_eq!(run_db(async move {
                        db.query_opt_text("SELECT state FROM turns WHERE id='t'", ())
                            .await.map_err(|error| error.to_string())
                    }).unwrap().as_deref(), Some("running"));
                    if provider_hold {
                        let db = callback_orch.db.local.clone();
                        run_db(async move {
                            db.execute("UPDATE jobs SET status='idle' WHERE id='j'", ())
                                .await.map_err(|error| error.to_string())
                        }).unwrap();
                    }
                    injected.store(true, std::sync::atomic::Ordering::SeqCst);
                    callback_orch.process_state.stop_and_remove("cold");
                    if replacement {
                        let db = callback_orch.db.local.clone();
                        run_db(async move {
                            db.execute_script(
                                "UPDATE runs SET status='live',error_message=NULL,exit_reason=NULL WHERE id='cold';
                                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                                   VALUES('successor','s','cold','j',2,'t','running','follow_up',2,2);
                                 UPDATE runtime_admission_requests SET state='active',lease_owner='replacement',lease_generation=2 WHERE request_id='req';",
                            ).await.map_err(|error| error.to_string())
                        }).unwrap();
                        callback_orch.process_state.prepare_admission_claim(
                            "cold".into(),
                            ProcessAdmissionClaim {
                                request_id: "req".into(),
                                workspace_key: "private-runtime".into(),
                                launch_key: "ordinary:cold".into(),
                                owner: "replacement".into(),
                                generation: 2,
                            },
                        );
                        callback_orch.process_state.register_process(
                            "cold".into(),
                            cairn_core::internal::agent_process::process::RunHandle::test_handle(Some("s"), Some("j")),
                        ).unwrap();
                        callback_orch.process_state.begin_turn("cold", "successor");
                    }
                    }))),
                }
            ).build());
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
                CountingBackend(starts.clone()),
            ));
            super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                .unwrap_err();
            assert!(fired.load(std::sync::atomic::Ordering::SeqCst));
            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
            assert!(delivery_returned(&orch, "j", "t").await);
            assert_eq!(
                diagnostics.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(!provider_hold),
            );
            assert_eq!(
                text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                if provider_hold { "cancelled" } else { "failed" }
            );
            if provider_hold {
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM provider_limit_holds WHERE id='hold'"
                    )
                    .await,
                    "active"
                );
                assert_eq!(
                    text(&orch, "SELECT current_turn_id FROM jobs WHERE id='j'").await,
                    "held"
                );
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='held'").await,
                    "yielded"
                );
                assert_eq!(
                    text(&orch, "SELECT status FROM jobs WHERE id='j'").await,
                    "running"
                );
                assert!(projections.load(std::sync::atomic::Ordering::SeqCst) > 0);
            }
            if replacement {
                assert_eq!(text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM operator_notifications WHERE kind='agent_failed'").await, "0");
                assert_eq!(
                    orch.process_state.get_current_turn_id("cold").as_deref(),
                    Some("successor")
                );
                let claim = orch.process_state.admission_claim("cold").unwrap();
                assert_eq!((claim.owner.as_str(), claim.generation), ("replacement", 2));
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "live"
                );
                assert_eq!(text(&orch, "SELECT CAST(error_message IS NULL AND exit_reason IS NULL AS TEXT) FROM runs WHERE id='cold'").await, "1");
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='successor'").await,
                    "running"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM runtime_admission_requests WHERE request_id='req'"
                    )
                    .await,
                    "active"
                );
            } else {
                assert_eq!(orch.process_state.has_process("cold"), Some(false));
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "crashed"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state FROM runtime_admission_requests WHERE request_id='req'"
                    )
                    .await,
                    "released"
                );
            }
        }
    }

    #[derive(Clone)]
    struct CapturingWriter(Arc<Mutex<Vec<u8>>>);
    impl Write for CapturingWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            self.0.lock().unwrap().extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }

    async fn lifecycle_fixture(
        name: &str,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        lifecycle_fixture_with_gc(name, None).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_join_whose_slot_lands_on_a_new_shard_is_queued_again_and_charged() {
        let (orch, mut lease, mut snapshot) = lifecycle_fixture("ordinary-join-race.db").await;
        let key = "codex:k@codex-1".to_string();
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json=?1 WHERE request_id='req'",
                (format!(
                    "{{\"residentProcessUnits\":1,\"serverInstanceKey\":\"{key}\",\"logicalStreamUnits\":1}}"
                ),),
            )
            .await
            .unwrap();
        lease.resource_claim.server_instance_key = Some(key.clone());
        snapshot.runtime_capability.claim.server_instance_key = Some(key.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        let enqueue_seq = || async {
            orch.db
                .local
                .query_opt_i64(
                    "SELECT enqueue_seq FROM runtime_admission_requests WHERE request_id='req'",
                    (),
                )
                .await
                .unwrap()
        };
        let place = enqueue_seq().await;

        let stale =
            cairn_core_base::storage::SharedServerRoom::new(std::collections::HashSet::from([
                key.clone()
            ]));
        let requeued = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::pin_shared_slot(&orch, &mut lease, &mut snapshot, &stale)
                    .map(|slot| matches!(slot, super::SharedSlot::Requeued))
            })
            .await
            .unwrap()
        };
        assert_eq!(requeued, Ok(true));
        let row = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, "queued");
        assert_eq!(
            row.resource_claim.server_instance_key.as_deref(),
            Some(key.as_str()),
            "not pinned"
        );
        assert_eq!(enqueue_seq().await, place, "queued in its place");

        let room = cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
        let now = chrono::Utc::now().timestamp();
        let decision = cairn_core_base::storage::lease_next_admission_within(
            &orch.db.local,
            "private-runtime",
            "lane",
            "owner",
            now,
            now + 300,
            cairn_core_base::storage::RuntimeResourceCapacity {
                resident_process_units: 0,
                logical_stream_units: u32::MAX,
            },
            None,
            None,
            cairn_core_base::storage::MemoryPriority::Interactive,
            None,
            None,
            Some(&room),
        )
        .await
        .unwrap();
        assert!(
            matches!(
                decision,
                cairn_core_base::storage::LeaseDecision::Blocked {
                    shortfall: cairn_core_base::storage::LaneShortfall::Units { active: 0, .. },
                    ..
                }
            ),
            "{decision:?}"
        );
    }

    fn set_ceiling(orch: &Orchestrator, ceiling: u32) {
        orch.update_settings(cairn_core::models::UpdateSettings {
            private_dedicated_process_capacity: Some(ceiling),
            ..Default::default()
        })
        .unwrap();
    }

    async fn queue_launch(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
        run_status: &str,
    ) {
        queue_launch_with(
            orch,
            template,
            n,
            run_status,
            cairn_core_base::storage::PreparedSessionStart::New {
                session_id: format!("s{n}"),
            },
            None,
        )
        .await;
    }

    async fn queue_launch_with(
        orch: &Orchestrator,
        template: &cairn_core_base::storage::PreparedOrdinaryLaunch,
        n: u32,
        run_status: &str,
        session_start: cairn_core_base::storage::PreparedSessionStart,
        provider_account_id: Option<&str>,
    ) -> cairn_core_base::storage::PreparedOrdinaryLaunch {
        orch.db.local.execute_script(format!("\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,current_session_id,created_at,updated_at) VALUES('j{n}','e','builder{n}','i','p','Builder','builder{n}','running','s{n}',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s{n}','j{n}','claude','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('r{n}','p','i','j{n}','s{n}','{run_status}','resume',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t{n}','s{n}','r{n}','j{n}',1,'pending','resume',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev{n}','r{n}','t{n}',1,'user','{{\"eventType\":\"user\",\"content\":\"queued {n}\",\"isError\":false}}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req{n}','private-runtime','lane','ordinary:r{n}','{{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}}',0,{n},'queued',NULL,0,NULL,1,1);"
        )).await.unwrap();
        let mut launch = template.clone();
        launch.request_id = format!("req{n}");
        launch.job_id = format!("j{n}");
        launch.run_id = format!("r{n}");
        launch.session_id = format!("s{n}");
        launch.turn_id = format!("t{n}");
        launch.session_start = session_start;
        launch.provider_account_id = provider_account_id.map(str::to_string);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, launch.clone())
            .await
            .unwrap();
        launch
    }

    async fn exclusive_ddl(orch: &Orchestrator, sql: &'static str) {
        orch.db
            .local
            .exclusive(move |conn| {
                Box::pin(async move {
                    conn.execute(sql, ()).await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
    }

    async fn request_state(orch: &Orchestrator, id: &str) -> (String, Option<String>) {
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, id)
            .await
            .unwrap()
            .unwrap();
        (request.state, request.failure_detail)
    }

    async fn text(orch: &Orchestrator, sql: &str) -> String {
        orch.db
            .local
            .query_opt(sql.to_string(), (), |row| row.text(0))
            .await
            .unwrap()
            .unwrap()
    }

    fn promote_and_settle(orch: &Orchestrator) {
        super::promote_private_lane_blocking(orch, "lane").unwrap();
        orch.private_lanes.wait_for_passes();
    }

    async fn promote_until_started(orch: &Orchestrator, run: &str) {
        for _ in 0..200 {
            promote_and_settle(orch);
            if orch.process_state.has_process(run) == Some(true) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} was never promoted");
    }

    async fn hold_cold_active(orch: &Orchestrator) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='active' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
    }

    async fn park_cold_warm(orch: &Orchestrator) {
        orch.db
            .local
            .execute("UPDATE turns SET state='complete' WHERE id='t'", ())
            .await
            .unwrap();
        orch.process_state.transition_to_warm("cold");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn saturation_queues_launches_past_the_grace_without_crashing_them() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-saturation.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        queue_launch(&orch, &snapshot, 3, "starting").await;

        assert_eq!(cairn_core::runs::reap::reap_stale_runs(&orch), 0);
        for run in ["r2", "r3"] {
            assert_eq!(
                text(&orch, &format!("SELECT status FROM runs WHERE id='{run}'")).await,
                "starting",
                "{run} must stay queued, not crashed"
            );
        }
        let positions: Vec<_> =
            cairn_core_base::storage::provider_admission_records(&orch.db.local, &[])
                .await
                .unwrap()
                .into_iter()
                .filter(|projection| projection.position.is_some())
                .map(|projection| (projection.owner.run_id.unwrap(), projection.position))
                .collect();
        assert_eq!(
            positions,
            vec![("r2".to_string(), Some(1)), ("r3".to_string(), Some(2))]
        );

        assert!(
            cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold")
        );
        promote_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(request_state(&orch, "req3").await.0, "queued");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoter_cancels_a_terminal_runs_request_and_takes_the_next_without_failing_the_job_twice(
    ) {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-terminal-head.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        queue_launch(&orch, &snapshot, 3, "starting").await;

        promote_and_settle(&orch);

        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run or turn is no longer launchable".to_string())
            )
        );
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("r3"), Some(true));
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j2'").await,
            "running"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='j2'"
            )
            .await,
            "1"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE run_id='r2' AND event_type<>'user'"
            )
            .await,
            "0"
        );
    }

    async fn queue_correction(orch: &Orchestrator) {
        orch.db.local.execute_script(
            "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                 expected_history_revision, send_generation, target_delivery_id, target_revision,
                 captured_turn_id, old_session_id, replacement_payload, cut_event_id,
                 cut_item_ordinal, continuation, stage, new_session_id, new_turn_id, new_run_id,
                 replacement_event_id, installed_revision, created_at)
               VALUES ('op', 'j', 'op', '{}', 0, 0, 'delivery', 0, 'old-turn', 'old-session',
                 '{\"text\":\"fixed\"}', 'cut', 0, '{\"kind\":\"cold\",\"reason\":\"r\",\"seed\":\"SEED\"}',
                 'installed', 's', 't', 'cold', 'corrected', 1, 1);
             INSERT INTO job_history_revisions(job_id, revision) VALUES ('j', 1);
             UPDATE jobs SET current_turn_id = 't' WHERE id = 'j';",
        ).await.unwrap();
    }

    async fn ownership_of_t(orch: &Orchestrator) -> super::CorrectionOwnership {
        orch.db
            .local
            .read(|conn| {
                Box::pin(async move {
                    cairn_db::storage::message_replacements::correction_ownership_conn(conn, "t")
                        .await
                })
            })
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_correction_starts_only_while_its_turn_owns_the_current_correction() {
        use super::CorrectionOwnership as Owned;
        let stale = "cancelled:launch_refused";
        for (case, mutation, ownership, detail, turn_after) in [
            ("current", "", Owned::Current, None, "running"),
            (
                "superseded",
                "UPDATE job_history_revisions SET revision = 2 WHERE job_id = 'j';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "head-moved",
                "INSERT INTO turns (id, session_id, sequence, state, start_reason, created_at, updated_at)
                   VALUES ('elsewhere', 'elsewhere', 1, 'complete', 'initial', 1, 1);
                 UPDATE jobs SET current_turn_id = 'elsewhere' WHERE id = 'j';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "orphaned-recovery",
                "DELETE FROM message_replacements; UPDATE turns SET start_reason = 'correction_recovery' WHERE id = 't';",
                Owned::Stale,
                Some(super::STALE_CORRECTION_REFUSAL),
                stale,
            ),
            (
                "rebound",
                "INSERT INTO runs (id, status, created_at, updated_at) VALUES ('later', 'starting', 1, 1);
                 UPDATE turns SET run_id = 'later' WHERE id = 't';",
                Owned::Current,
                Some("run or turn is no longer launchable"),
                "pending:later",
            ),
            (
                "reserved",
                "INSERT INTO message_replacements (id, job_id, idempotency_key, request_payload,
                     expected_history_revision, send_generation, target_delivery_id, target_revision,
                     captured_turn_id, captured_run_id, old_session_id, replacement_payload,
                     cut_event_id, cut_item_ordinal, stage, created_at)
                   VALUES ('edit', 'j', 'edit', '{}', 1, 0, 'corrected-delivery', 0, 't', 'cold',
                     's', '{\"text\":\"again\"}', 'corrected', 0, 'reserved', 2);",
                Owned::Blocked,
                Some(super::BLOCKED_CORRECTION_REFUSAL),
                "pending:",
            ),
        ] {
            let (orch, request, snapshot) =
                lifecycle_fixture(&format!("ordinary-correction-{case}.db")).await;
            queue_correction(&orch).await;
            if !mutation.is_empty() {
                orch.db.local.execute_batch(mutation).await.unwrap();
            }
            assert_eq!(ownership_of_t(&orch).await, ownership, "{case}");
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = starts.clone();
            let _backend = cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );

            let started =
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                    .unwrap();

            assert_eq!(started, detail.is_none(), "{case}");
            assert_eq!(
                starts.load(std::sync::atomic::Ordering::SeqCst),
                usize::from(detail.is_none()),
                "{case}: a refused correction starts nothing, ordinary fallback included"
            );
            let Some(detail) = detail else {
                continue;
            };
            assert_eq!(
                request_state(&orch, "req").await,
                ("cancelled".to_string(), Some(detail.to_string())),
                "{case}"
            );
            assert_eq!(
                text(
                    &orch,
                    "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
                )
                .await,
                format!("exited:{}", super::LAUNCH_SUPERSEDED_EXIT_REASON),
                "{case}"
            );
            let turn = if turn_after == stale {
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            } else {
                "SELECT state || ':' || COALESCE(run_id, '') FROM turns WHERE id='t'"
            };
            assert_eq!(text(&orch, turn).await, turn_after, "{case}");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_queued_correction_ends_its_ownership_and_nothing_delivers_it() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stop-queued-correction.db").await;
        queue_correction(&orch).await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );

        cairn_core::internal::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();
        promote_and_settle(&orch);

        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            "cancelled:user_stop"
        );
        assert_eq!(
            ownership_of_t(&orch).await,
            super::CorrectionOwnership::Stale
        );
        assert_eq!(request_state(&orch, "req").await.0, "cancelled");
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
    }

    async fn assert_queued_input_delivered_once(stdin: &Mutex<Vec<u8>>, message: &str) {
        let input = tokio::time::timeout(std::time::Duration::from_secs(10), async {
            loop {
                {
                    let bytes = stdin.lock().unwrap();
                    if bytes.ends_with(b"\n") {
                        break String::from_utf8(bytes.clone()).unwrap();
                    }
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!("timed out waiting for a complete provider input line for {message:?}")
        });
        assert_eq!(
            input.matches(message).count(),
            1,
            "captured input: {input:?}"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_job_of_a_queued_launch_withdraws_its_row_and_leaves_the_job_steerable() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stop-queued.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();

        orch.db.local.execute_script(
            r#"
            UPDATE jobs SET model='opus', current_turn_id='t' WHERE id='j';
            INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, start_mode, started_at, created_at, updated_at)
              VALUES('prior','p','i','j','s','exited','fresh',1,1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, started_at, created_at, updated_at)
              VALUES('prior-turn','s','prior','j',0,'complete','initial',1,1,1);
            UPDATE turns SET predecessor_id='prior-turn' WHERE id='t';
            INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at, operator_author_provenance)
              VALUES('stop-input','j','keep this queued input','queue',1,2,
                     '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}');
            INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('stop-event','cold','s','t',2,2,'user',
                     '{"eventType":"user","content":"keep this queued input","queuedMessageId":"stop-input",
                       "raw":{"continuation_queue_claim":true}}',2);
            "#,
        ).await.unwrap();
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    cairn_db::storage::skyline_watermarks::record_event_insert(conn, "stop-event")
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        cairn_core::internal::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert_eq!(request_state(&orch, "req").await.0, "cancelled");
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "cancelled"
        );
        assert!(
            !cairn_core::messages::delivery::head_turn_active_sync(&orch.db.local, "j"),
            "a stopped queued launch must not leave the job reading as mid-turn"
        );

        seed_builder_execution_snapshot(&orch).await;
        let stdin: Arc<Mutex<Vec<u8>>> = Arc::default();
        let captured = stdin.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || {
                    Box::new(super::super::lifecycle::testing::RegisteringBackend(
                        captured.clone(),
                    ))
                },
            );
        cairn_core::execution::jobs::lifecycle::continue_job_impl(
            cairn_core::execution::jobs::WakeCause::Operator,
            &orch,
            "j",
            None,
            None,
            None,
        )
        .unwrap();
        assert_queued_input_delivered_once(&stdin, "keep this queued input").await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_http_activation_returns_queued_input_for_one_successor_delivery() {
        assert_http_input_replay(true).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn failed_stateless_http_attach_returns_queued_input_for_one_successor_delivery() {
        assert_http_input_replay(false).await;
    }

    async fn assert_http_input_replay(leased: bool) {
        use cairn_core::credentials::{ApiProvider, ProviderAuth};
        use cairn_core::internal::backends::http_loop::scripted::chat_text;
        use cairn_models::interface::complete::{
            Complete, CompletionCall, CompletionError, CompletionReply,
        };
        use std::sync::mpsc;
        use std::time::Duration;

        struct GatedComplete {
            requests: mpsc::Sender<serde_json::Value>,
            release: Mutex<mpsc::Receiver<()>>,
        }

        impl Complete for GatedComplete {
            fn complete(
                &self,
                call: CompletionCall<'_>,
            ) -> Result<CompletionReply, CompletionError> {
                self.requests.send(call.body).unwrap();
                self.release
                    .lock()
                    .unwrap()
                    .recv()
                    .map_err(|error| CompletionError::Stream(error.to_string()))?;
                Ok(chat_text("successor answer"))
            }
        }

        let (mut orch, lease, mut snapshot) = lifecycle_fixture("http-activation-replay.db").await;
        let (requests, bodies) = mpsc::channel();
        let (release, resume) = mpsc::channel();
        let complete = GatedComplete {
            requests,
            release: Mutex::new(resume),
        };
        let mut runtime = orch.models_runtime().clone();
        runtime.complete = Arc::new(complete);
        orch.set_models_runtime_for_test(runtime);
        orch.add_account(
            ApiProvider::OpenRouter,
            "Replay fixture".into(),
            ProviderAuth::ApiKey {
                value: "sk-or-replay-fixture".into(),
            },
            None,
        )
        .unwrap();
        seed_builder_execution_snapshot(&orch).await;
        snapshot.model = "openrouter/auto".into();
        orch.db.local.execute_script(
            r#"
            UPDATE jobs SET model='openrouter/auto', current_turn_id='t' WHERE id='j';
            UPDATE sessions SET backend='openrouter' WHERE id='s';
            INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, start_mode, started_at, created_at, updated_at)
              VALUES('prior','p','i','j','s','exited','fresh',1,1,1);
            INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, started_at, created_at, updated_at)
              VALUES('prior-turn','s','prior','j',0,'complete','initial',1,1,1);
            UPDATE turns SET start_reason='follow_up', predecessor_id='prior-turn' WHERE id='t';
            INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at, operator_author_provenance)
              VALUES('http-input','j','operator replay marker','queue',1,2,
                     '{"kind":"operator","principal":{"kind":"machine","device_id":"fixture"}}');
            UPDATE events SET data='{"eventType":"user","content":"operator replay marker","queuedMessageId":"http-input",
                                     "raw":{"continuation_queue_claim":true}}' WHERE id='ev';
            "#,
        ).await.unwrap();
        let continue_job = || {
            let launching = orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::lifecycle::continue_job_impl(
                    cairn_core::execution::jobs::WakeCause::Operator,
                    &launching,
                    "j",
                    None,
                    None,
                    None,
                )
            })
        };
        let push = if leased {
            let push = brief(&orch, "cold", "t", "j").await;
            exclusive_ddl(
                &orch,
                "CREATE TRIGGER refuse_http_activation BEFORE UPDATE ON runtime_admission_requests
                 WHEN OLD.request_id='req' AND OLD.state='starting' AND NEW.state='active'
                 BEGIN SELECT RAISE(ABORT, 'fixture refused HTTP activation'); END",
            )
            .await;
            snapshot.prompt = "operator replay marker".into();
            let launching = orch.clone();
            let error = tokio::task::spawn_blocking(move || {
                super::start_leased_for_test(&launching, lease, snapshot, None)
            })
            .await
            .unwrap()
            .unwrap_err();
            assert!(error.contains("fixture refused HTTP activation"), "{error}");
            assert!(delivery_returned(&orch, "j", "t").await);
            orch.mark_startup_recovery_ready();
            push
        } else {
            use cairn_core::internal::orchestrator::attention_push as attention;
            orch.db
                .local
                .execute_script(
                    "UPDATE jobs SET current_turn_id='prior-turn' WHERE id='j';
                 UPDATE runtime_admission_requests SET state='released' WHERE request_id='req';
                 UPDATE runs SET status='exited' WHERE id='cold';
                 UPDATE turns SET state='cancelled', predecessor_id=NULL WHERE id='t';
                 DELETE FROM events WHERE id='ev';
                 UPDATE queued_messages SET delivered_at=NULL WHERE id='http-input';",
                )
                .await
                .unwrap();
            let (push, _) = attention::push(
                &orch.db.local,
                "j",
                "cairn://p/P/1",
                attention::Wake::Wake,
                attention::Boundary::Event,
                "direct:http-attach",
            )
            .await
            .unwrap();
            exclusive_ddl(
                &orch,
                "CREATE TRIGGER refuse_http_attach BEFORE UPDATE ON turns
                 WHEN OLD.job_id='j' AND NEW.state='running'
                 BEGIN SELECT RAISE(ABORT, 'fixture refused HTTP attachment'); END",
            )
            .await;
            orch.mark_startup_recovery_ready();
            let error = continue_job().await.unwrap().unwrap_err();
            assert!(error.contains("fixture refused HTTP attachment"), "{error}");
            exclusive_ddl(&orch, "DROP TRIGGER refuse_http_attach").await;
            push
        };
        assert!(
            cairn_core::internal::orchestrator::attention_push::list_pending(&orch.db.local, "j")
                .await
                .unwrap()
                .iter()
                .any(|pending| pending.id == push)
        );
        assert!(matches!(bodies.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert!(delivery_returned(&orch, "j", "t").await);
        assert_eq!(
            text(&orch, "SELECT CASE WHEN delivered_at IS NULL THEN 'pending' ELSE 'delivered' END FROM queued_messages WHERE id='http-input'").await,
            "pending"
        );

        assert_eq!(text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE event_type='attention:briefing' OR data LIKE '%operator replay marker%'").await, "0");

        continue_job().await.unwrap().unwrap();
        let successor = text(&orch, "SELECT current_turn_id FROM jobs WHERE id='j'").await;
        assert_ne!(successor, "t");
        let (body, bodies) = tokio::task::spawn_blocking(move || {
            (
                bodies
                    .recv_timeout(Duration::from_secs(10))
                    .expect("the successor reaches the HTTP completion boundary"),
                bodies,
            )
        })
        .await
        .unwrap();
        let requests = serde_json::to_string(&body).unwrap();
        assert_eq!(
            text(
                &orch,
                "SELECT r.status || ':' || t.state FROM jobs j
                 JOIN turns t ON t.id=j.current_turn_id
                 JOIN runs r ON r.id=t.run_id WHERE j.id='j'",
            )
            .await,
            "live:running"
        );
        assert_eq!(text(&orch, "SELECT CASE WHEN delivered_at IS NULL THEN 'pending' ELSE 'delivered' END FROM queued_messages WHERE id='http-input'").await, "delivered");
        assert!(matches!(bodies.try_recv(), Err(mpsc::TryRecvError::Empty)));
        assert_eq!(requests.matches("operator replay marker").count(), 1);
        assert_eq!(
            requests
                .matches("Attention update (wake): cairn://p/p/1")
                .count(),
            1,
            "{requests}"
        );
        assert_eq!(
            orch.db.local.query_opt_text(
                "SELECT e.turn_id FROM attention_pushes p JOIN events e ON e.id=p.delivered_event_id
                 WHERE p.id=?1 AND e.event_type='attention:briefing'",
                (push,),
            ).await.unwrap(),
            Some(successor)
        );
        release.send(()).unwrap();
    }

    async fn brief(orch: &Orchestrator, run: &str, turn: &str, recipient: &str) -> String {
        use cairn_core::internal::orchestrator::attention_push as attention;
        orch.db.local.execute_script(format!(
            "INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('brief-{turn}','{run}','{turn}',2,'attention:briefing','{{}}',1,1);"
        )).await.unwrap();
        let (id, _) = attention::push(
            &orch.db.local,
            recipient,
            "cairn://p/P/1",
            attention::Wake::Wake,
            attention::Boundary::Event,
            &format!("direct:{turn}"),
        )
        .await
        .unwrap();
        assert_eq!(
            attention::stamp_delivered(
                &orch.db.local,
                std::slice::from_ref(&id),
                &format!("brief-{turn}")
            )
            .await
            .unwrap(),
            1
        );
        id
    }

    async fn delivery_returned(orch: &Orchestrator, recipient: &str, turn: &str) -> bool {
        let pending = cairn_core::internal::orchestrator::attention_push::list_pending(
            &orch.db.local,
            recipient,
        )
        .await
        .unwrap()
        .len();
        let briefings = text(
            orch,
            &format!("SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE id='brief-{turn}'"),
        )
        .await;
        match (pending, briefings.as_str()) {
            (1, "0") => true,
            (0, "1") => false,
            other => panic!("a delivery is undone whole or not at all, got {other:?}"),
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_launch_returns_its_turns_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-cancel-returns-wake.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;
        assert!(!delivery_returned(&orch, "j2", "t2").await);

        promote_and_settle(&orch);

        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cancelled_launch_keeps_a_delivery_its_run_already_carried() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-cancel-keeps-delivery.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        orch.db
            .local
            .execute("UPDATE runs SET started_at=1 WHERE id='r2'", ())
            .await
            .unwrap();
        brief(&orch, "r2", "t2", "j2").await;

        promote_and_settle(&orch);

        assert_eq!(request_state(&orch, "req2").await.0, "cancelled");
        assert!(!delivery_returned(&orch, "j2", "t2").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn recovery_withdrawal_returns_the_launchs_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-recover-returns-wake.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;
        let db = &orch.db.local;
        db.execute_script(
            r#"
            INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at)
              VALUES('withdrawn-input','j2','resume with this','queue',1,2);
            INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
              VALUES('withdrawn-event','r2','t2',3,2,'user',
                     '{"queuedMessageId":"withdrawn-input","raw":{"continuation_queue_claim":true}}',2);
            "#,
        )
        .await
        .unwrap();

        super::recover_on_startup(&orch).await;

        assert_eq!(
            db.query_opt_text(
                "SELECT content FROM queued_messages WHERE id='withdrawn-input' AND delivered_at IS NULL",
                (),
            )
            .await
            .unwrap()
            .as_deref(),
            Some("resume with this"),
        );
        assert!(db
            .query_opt_text("SELECT id FROM events WHERE id='withdrawn-event'", ())
            .await
            .unwrap()
            .is_none());

        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run settled before admission".to_string())
            )
        );
        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_interrupted_orphan_withdrawal_leaves_row_and_wake_together() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-orphan-atomic.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state='released' WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "crashed").await;
        brief(&orch, "r2", "t2", "j2").await;
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER interrupt_withdrawal BEFORE UPDATE OF state ON runtime_admission_requests
             WHEN NEW.state = 'cancelled' BEGIN SELECT RAISE(ABORT, 'interrupted withdrawal'); END;",
        )
        .await;
        let sweep = |orch: Orchestrator| {
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::withdraw_orphaned_ordinary_admissions(&orch)
            })
        };

        assert_eq!(sweep(orch.clone()).await.unwrap(), 0);
        assert_eq!(request_state(&orch, "req2").await.0, "queued");
        assert!(
            !delivery_returned(&orch, "j2", "t2").await,
            "the failed write took the revert with it"
        );

        exclusive_ddl(&orch, "DROP TRIGGER interrupt_withdrawal").await;
        assert_eq!(sweep(orch.clone()).await.unwrap(), 1);
        assert_eq!(request_state(&orch, "req2").await.0, "cancelled");
        assert!(delivery_returned(&orch, "j2", "t2").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_warm_race_handoff_returns_the_wake_and_a_sent_one_keeps_it() {
        use super::super::lifecycle::testing::{assert_exact_delivery_refusal, RefusingControl};

        let reason = "queued warm handoff refused this prompt";
        for (has_control, refused, is_operator, unwritable) in [
            (false, false, false, false),
            (true, true, false, false),
            (true, false, false, false),
            (true, true, true, false),
            (true, false, true, false),
            (true, true, false, true),
        ] {
            let (orch, request, mut snapshot) = lifecycle_fixture(&format!(
                "ordinary-warm-race-wake-{has_control}-{refused}-{is_operator}-{unwritable}.db"
            ))
            .await;
            snapshot.initial_input_is_operator = is_operator;
            orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1,1)", ()).await.unwrap();
            brief(&orch, "cold", "t", "j").await;
            orch.db.local.execute_script(
                r#"
                INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at)
                  VALUES('warm-input','j','queued hello','queue',1,2);
                INSERT INTO events(id, run_id, turn_id, sequence, timestamp, event_type, data, created_at)
                  VALUES('warm-input-event','cold','t',3,2,'user',
                         '{"queuedMessageId":"warm-input","raw":{"continuation_queue_claim":true}}',2);
                INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,created_at,resolved_at,resolution_json,successor_turn_id)
                  VALUES('w','j','cold','s','t','tool','{"kind":"duration"}','duration','resolved',1,1,'the waited result','t');
                "#,
            ).await.unwrap();
            let delivered = Arc::new(Mutex::new(Vec::new()));
            let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let stdin = Arc::new(Mutex::new(has_control.then(|| {
                Box::new(RefusingControl {
                    failed_send_author: None,
                    open_error: "unexpected queued cold open",
                    next_send_error: refused.then_some(reason),
                    delivered: delivered.clone(),
                    receipt_reads: receipt_reads.clone(),
                    author: if is_operator {
                        InputAuthor::Operator
                    } else {
                        InputAuthor::Cairn
                    },
                })
                    as Box<dyn cairn_core::internal::agent_process::process::SessionControl>
            })));
            let handle = cairn_core::internal::agent_process::process::RunHandle::new(
                Arc::new(Mutex::new(None)),
                stdin,
                Some("s".into()),
                Some("j".into()),
            );
            orch.process_state
                .register_process("warm".into(), handle)
                .unwrap();
            orch.process_state.transition_to_warm("warm");
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
                CountingBackend(starts.clone()),
            ));

            if unwritable {
                exclusive_ddl(
                    &orch,
                    "CREATE TRIGGER unwritable_notice BEFORE INSERT ON suppressed_wakes
                     WHEN NEW.source_kind='refused_result' BEGIN SELECT RAISE(ABORT, 'unwritable'); END;",
                )
                .await;
            }
            let identity = orch.process_state.capture_process_identity("warm").unwrap();
            let result = super::start_leased(
                &orch,
                super::OrdinaryLease::Private(request),
                snapshot.clone(),
            );

            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert_eq!(
                text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
                "warm",
                "the turn was bound to the live warm run before the send"
            );
            if has_control && !refused {
                assert!(result.is_ok(), "{result:?}");
                assert!(delivered.lock().unwrap()[0].contains("queued hello"));
                assert!(!delivery_returned(&orch, "j", "t").await);
                continue;
            }
            let error = result.expect_err("the warm process did not take the prompt");
            if unwritable {
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                    "running"
                );
                exclusive_ddl(&orch, "DROP TRIGGER unwritable_notice").await;
                let settled = "SELECT t.state || ':' || (SELECT COUNT(*) FROM events WHERE id='warm-input-event')
                                 || ':' || (SELECT COUNT(*) FROM suppressed_wakes WHERE source_ref='w')
                                 FROM turns t WHERE t.id='t'";
                for _ in 0..500 {
                    if text(&orch, settled).await != "running:1:0" {
                        break;
                    }
                    tokio::time::sleep(std::time::Duration::from_millis(10)).await;
                }
                assert_eq!(
                    text(&orch, settled).await,
                    "failed:0:1",
                    "the failure, the returned claim and the kept result land together"
                );
                continue;
            }
            assert_eq!(
                text(
                    &orch,
                    "SELECT status || ':' || exit_reason FROM runs WHERE id='cold'"
                )
                .await,
                "exited:warm_race_reused",
                "the cold run that lost the race is closed even when the warm send fails"
            );
            assert!(
                text(
                    &orch,
                    "SELECT content FROM suppressed_wakes WHERE source_kind='refused_result' AND delivered_at IS NULL"
                )
                .await
                .contains("the waited result"),
                "the wait's result outlives the turn that could not deliver it"
            );
            assert!(
                delivery_returned(&orch, "j", "t").await,
                "a prompt the agent never got consumes nothing it carried"
            );
            assert!(orch
                .db
                .local
                .query_opt_text(
                    "SELECT id FROM queued_messages WHERE id='warm-input' AND delivered_at IS NULL",
                    (),
                )
                .await
                .unwrap()
                .is_some());
            assert_eq!(started(&receipt_reads), 0);
            assert_eq!(
                orch.process_state.get_occupancy("warm"),
                Some(cairn_core::internal::agent_process::process::RunOccupancy::Idle),
                "failed delivery must release the attached successor"
            );
            if !refused {
                assert_eq!(
                    text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                    "cancelled",
                    "missing control is withdrawal, not a provider refusal",
                );
                continue;
            }
            assert_eq!(error, reason);
            assert_exact_delivery_refusal(&orch, "warm", "t", reason).await;
            assert_eq!(
                text(
                    &orch,
                    "SELECT CAST(COUNT(*) AS TEXT) FROM events
                    WHERE run_id='cold' AND event_type='system:error'"
                )
                .await,
                "0",
            );

            orch.db.local.execute_script(
                "INSERT INTO turns(id,session_id,run_id,job_id,sequence,predecessor_id,state,start_reason,created_at,updated_at)
                 VALUES('retry','s','warm','j',2,'t','pending','follow_up',2,2);
                 UPDATE jobs SET current_turn_id='retry' WHERE id='j';",
            ).await.unwrap();
            let retry = cairn_core_base::storage::PreparedOrdinaryLaunch {
                turn_id: "retry".into(),
                run_id: "warm".into(),
                prompt: "queued retry".into(),
                ..snapshot
            };
            {
                let lock = orch.job_launch_lock("j");
                let _guard = lock.lock().unwrap();
                cairn_core::execution::jobs::lifecycle::deliver_prepared_warm_continuation(
                    &orch,
                    &orch.db.local,
                    "warm",
                    &retry,
                    "p",
                )
                .unwrap();
            }
            assert_eq!(
                orch.process_state.capture_process_identity("warm"),
                Some(identity)
            );
            let inputs = delivered.lock().unwrap();
            assert!(inputs[0].contains("queued hello"));
            assert!(inputs[1].contains("queued retry"));
            assert!(!inputs[1].contains("queued hello"));
            assert_eq!(started(&receipt_reads), 1);
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_result_deferred_behind_an_unconfirmed_turn_starts_its_own_turn_when_that_ends() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-deferred-result.db").await;
        seed_builder_execution_snapshot(&orch).await;
        orch.mark_startup_recovery_ready();
        orch.db.local.execute_script(
            r#"
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at)
              VALUES('warm','p','i','j','s','live',1,1,1);
            INSERT INTO agent_waits(id,job_id,run_id,session_id,predecessor_turn_id,tool_use_id,condition_json,kind,state,created_at,resolved_at,resolution_json,successor_turn_id)
              VALUES('w','j','cold','s','t','tool','{"kind":"duration"}','duration','resolved',1,1,'the waited result','t');
            "#,
        ).await.unwrap();
        let working = Arc::new(AtomicBool::new(true));
        let still_working = working.clone();
        let client = Arc::new(
            cairn_models::codex::app_server::AppServerClient::for_test_responding(
                move |request| match request["method"].as_str() {
                    Some("thread/read") => {
                        let turns = if still_working.load(Ordering::SeqCst) {
                            serde_json::json!([{"id": "unconfirmed", "status": "inProgress"}])
                        } else {
                            serde_json::json!([])
                        };
                        Ok(
                            serde_json::json!({"result": {"thread": {"id": "native", "turns": turns}}}),
                        )
                    }
                    _ => Ok(serde_json::json!({"result": {}})),
                },
                Default::default(),
            ),
        );
        let control: Box<dyn cairn_core::internal::agent_process::process::SessionControl> =
            Box::new(cairn_models::session::codex::CodexControl::new(
                client,
                "native".into(),
                "/tmp".into(),
                None,
                None,
                None,
                Arc::new(Mutex::new(None)),
            ));
        let handle = cairn_core::internal::agent_process::process::RunHandle::new(
            Arc::new(Mutex::new(None)),
            Arc::new(Mutex::new(Some(control))),
            Some("s".into()),
            Some("j".into()),
        );
        orch.process_state
            .register_process("warm".into(), handle)
            .unwrap();
        orch.process_state.transition_to_warm("warm");
        orch.process_state.mark_input_unconfirmed("warm");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );

        let leased = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::start_leased(&leased, super::OrdinaryLease::Private(request), snapshot)
        })
        .await
        .unwrap()
        .unwrap();
        let owed = "SELECT source_kind || ':' || (delivered_at IS NULL) FROM suppressed_wakes
                     WHERE source_ref='w' AND content LIKE '%the waited result%'";
        assert_eq!(text(&orch, owed).await, "durable_wait:1");
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(started(&starts), 0, "the unconfirmed turn is still working");
        assert_eq!(text(&orch, owed).await, "durable_wait:1");

        orch.db
            .local
            .execute(
                "UPDATE turns SET ended_at=ended_at-120, updated_at=updated_at-120 WHERE id='t'",
                (),
            )
            .await
            .unwrap();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            text(&orch, owed).await,
            "durable_wait:1",
            "with its launch backoff over, only the working turn holds the result back"
        );
        working.store(false, Ordering::SeqCst);
        for _ in 0..500 {
            if text(&orch, owed).await == "durable_wait:0" {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("nothing carried the deferred result after the turn ahead of it ended");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stopping_a_queued_launch_returns_its_attention_delivery() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-stop-returns-wake.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        brief(&orch, "cold", "t", "j").await;

        cairn_core::internal::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert!(delivery_returned(&orch, "j", "t").await);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_refused_start_a_hold_owns_is_recorded_held_not_failed() {
        let error =
            "Queued: not paced, the work runs on agy, which has no subscription account to pace";
        for armed in [true, false] {
            refused_start_leaves_a_replacement_alone(error, armed).await;
        }
        for armed in [true, false] {
            let (orch, _, _) =
                lifecycle_fixture(&format!("ordinary-held-refusal-{armed}.db")).await;
            brief(&orch, "cold", "t", "j").await;
            if armed {
                cairn_attention::wakes::provider_limits::arm_queue_hold(
                    &orch.db.local,
                    "j",
                    cairn_attention::wakes::provider_limits::HoldKind::Launch,
                    None,
                    1,
                )
                .await
                .unwrap();
            }

            super::terminalize_failed_start(
                &orch,
                "cold",
                "s",
                "j",
                "t",
                error,
                cairn_core::internal::orchestrator::attention_push::TurnDelivery::NeverSent,
                None,
                None,
            );

            assert!(delivery_returned(&orch, "j", "t").await, "armed={armed}");
            let errors = text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM events
                  WHERE run_id='cold' AND event_type='system:error'",
            )
            .await;
            let turn = text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'",
            )
            .await;
            let run = text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'",
            )
            .await;
            if armed {
                assert_eq!(text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM operator_notifications WHERE kind='agent_failed'").await, "0");
                assert_eq!(errors, "0");
                assert_eq!(turn, "cancelled:launch_refused");
                assert_eq!(run, "crashed:supply_held");
                assert_eq!(
                    text(&orch, "SELECT status FROM jobs WHERE id='j'").await,
                    "pending"
                );
            } else {
                assert_eq!(errors, "1");
                assert_eq!(turn, "failed:");
                assert_eq!(run, "crashed:session_start_failed");
            }
        }
    }

    async fn refused_start_leaves_a_replacement_alone(error: &str, armed: bool) {
        let (orch, _, _) =
            lifecycle_fixture(&format!("ordinary-refusal-replaced-{armed}.db")).await;
        if armed {
            cairn_attention::wakes::provider_limits::arm_queue_hold(
                &orch.db.local,
                "j",
                cairn_attention::wakes::provider_limits::HoldKind::Launch,
                None,
                1,
            )
            .await
            .unwrap();
        }
        orch.db.local.execute_script(
            "INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at)
               VALUES('newer','p','i','j','s','starting','resume',5,5);
             UPDATE turns SET run_id='newer' WHERE id='t';",
        ).await.unwrap();

        super::terminalize_failed_start(
            &orch,
            "cold",
            "s",
            "j",
            "t",
            error,
            cairn_core::internal::orchestrator::attention_push::TurnDelivery::NeverSent,
            None,
            None,
        );

        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='newer'").await,
            "starting",
            "the obsolete refusal does not settle the replacement's run"
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "pending",
            "a turn reattached to the replacement is not withdrawn"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            if armed {
                "crashed:supply_held"
            } else {
                "crashed:session_start_failed"
            },
            "only the obsolete run is retired"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM operator_notifications WHERE kind='agent_failed'"
            )
            .await,
            "0"
        );
        assert_eq!(
            text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM parent_wakes").await,
            "0"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM events WHERE event_type='system:error'"
            )
            .await,
            "0"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_terminal_admission_wakes_the_owner_once_with_the_node_and_original_error() {
        let reason = "provider refused to start";
        for parent in ["thread", "issue", "operator", "task"] {
            let (orch, request, snapshot) =
                lifecycle_fixture(&format!("ordinary-terminal-{parent}.db")).await;
            let db = &orch.db.local;
            db.execute_script(if parent == "thread" {
                "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('parent','p','design','active','none',1,1);
                 UPDATE issues SET parent_thread_id='parent' WHERE id='i';"
            } else if parent == "issue" {
                "INSERT INTO issues(id,project_id,number,title,status,progress,attention,created_at,updated_at)
                    VALUES('parent','p',2,'Parent','active','active','none',1,1);
                 INSERT INTO jobs(id,issue_id,project_id,uri_segment,status,created_at,updated_at)
                    VALUES('owner','parent','p','coordinator','idle',1,1);
                 INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('owner-session','owner','claude','open',1,1,1);
                 UPDATE jobs SET current_session_id='owner-session' WHERE id='owner';
                 UPDATE issues SET parent_issue_id='parent',parent_job_id='owner' WHERE id='i';"
            } else if parent == "task" {
                "INSERT INTO threads(id,project_id,name,status,attention,created_at,updated_at) VALUES('parent','p','design','active','none',1,1);
                 UPDATE issues SET parent_thread_id='parent' WHERE id='i';
                 INSERT INTO jobs(id,issue_id,project_id,uri_segment,status,created_at,updated_at)
                     VALUES('owner','i','p','builder','running',1,1);
                 UPDATE jobs SET parent_job_id='owner' WHERE id='j';"
            } else {
                "SELECT 1;"
            }).await.unwrap();
            let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
                RegisterThenFailBackend {
                    reason,
                    receipt_reads: receipt_reads.clone(),
                },
            ));
            let error =
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                    .unwrap_err();
            assert_eq!(error, reason);
            assert_eq!(started(&receipt_reads), 0);
            super::terminalize_failed_start(
                &orch,
                "cold",
                "s",
                "j",
                "t",
                reason,
                cairn_core::internal::orchestrator::attention_push::TurnDelivery::NeverSent,
                None,
                None,
            );
            let now = chrono::Utc::now().timestamp();
            cairn_core::notifications::parent_wakes::deliver_due_in(&orch, db, now + 1).await;
            cairn_core::notifications::parent_wakes::deliver_due_in(&orch, db, now + 2).await;
            let messages = db
                .query_all(
                    "SELECT content FROM messages WHERE instr(content, ?1) > 0",
                    (reason,),
                    |row| row.text(0),
                )
                .await
                .unwrap();
            if parent == "task" {
                assert!(messages.is_empty(), "{messages:?}");
                assert_eq!(
                    db.query_opt_i64("SELECT count(*) FROM parent_wakes WHERE source_id='t'", ())
                        .await
                        .unwrap(),
                    Some(0)
                );
                assert_eq!(
                    db.query_opt_i64(
                        "SELECT count(*) FROM operator_notifications WHERE kind='agent_failed'",
                        ()
                    )
                    .await
                    .unwrap(),
                    Some(0)
                );
                continue;
            }
            let uri = cairn_core::messages::delivery::node_uri_for_job(db, "j")
                .await
                .unwrap();
            if parent == "operator" {
                assert!(messages.is_empty(), "{messages:?}");
                let entries = cairn_core::notifications::read_project(
                    db,
                    db,
                    &cairn_core::notifications::HoldRegistry::default(),
                    "p",
                    cairn_core::notifications::NotificationView::All,
                    now + 2,
                    &Default::default(),
                )
                .await
                .unwrap();
                let failures: Vec<_> = entries
                    .iter()
                    .filter(|entry| entry.key == "agent_failed:t")
                    .collect();
                assert_eq!(failures.len(), 1, "{entries:?}");
                assert_eq!(failures[0].source_uri, uri);
                assert!(failures[0].summary.ends_with(reason), "{failures:?}");
                continue;
            }
            assert_eq!(messages.len(), 1, "{parent}: {messages:?}");
            assert!(messages[0].contains(&uri), "{messages:?}");
            assert_eq!(
                text(&orch, "SELECT state FROM parent_wakes WHERE source_id='t'").await,
                "delivered"
            );
            assert_eq!(text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM operator_notifications WHERE kind='agent_failed'").await, "0");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stop_and_start_failure_settle_queued_launches_through_one_transition() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-one-transition.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        queue_launch(&orch, &snapshot, 2, "starting").await;
        let mut admission = orch.db.local.subscribe_provider_admission_changes();
        admission.mark_unchanged();

        cairn_core::internal::orchestrator::lifecycle::stop_job(&orch, "j").unwrap();

        assert_eq!(
            request_state(&orch, "req").await,
            (
                "cancelled".to_string(),
                Some("run exited before admission".to_string())
            )
        );
        assert!(
            admission.has_changed().unwrap(),
            "the stop path woke the promoter"
        );
        admission.mark_unchanged();

        cairn_core::execution::jobs::mark_job_start_failed(
            &orch,
            &orch.db.local,
            "j2",
            "boom",
            false,
        )
        .await;

        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r2'").await,
            "crashed"
        );
        assert_eq!(
            request_state(&orch, "req2").await,
            (
                "cancelled".to_string(),
                Some("run crashed before admission".to_string())
            )
        );
        assert!(
            admission.has_changed().unwrap(),
            "the start-failed path woke the promoter"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn blocked_head_evicts_one_unprotected_warm_process_under_a_unit_ceiling() {
        let gc = Arc::new(
            cairn_core::internal::agent_process::gc::WarmProcessGC::with_probe(
                6,
                Arc::new(
                    cairn_core::internal::agent_process::memory::StubMemoryProbe::new(Some(
                        cairn_core::internal::agent_process::memory::SystemMemory {
                            total: 64 << 30,
                            available: 32 << 30,
                        },
                    )),
                ),
            ),
        );
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("ordinary-unit-eviction.db", Some(gc)).await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        park_cold_warm(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        promote_and_settle(&orch);
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
        assert_eq!(request_state(&orch, "req").await.0, "released");

        promote_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoter_continues_a_launch_whose_own_enqueue_claim_is_still_held() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-own-claim.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));
        let enqueue_claim = orch.claim_job_launch("j", "cold");
        assert!(
            super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );
        drop(enqueue_claim);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn enqueue_holds_the_launch_claim_until_the_row_is_durable() {
        let (orch, _, _) = lifecycle_fixture("ordinary-claim-ordering.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        orch.db
            .local
            .execute_script(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE turns SET run_id=NULL WHERE id='t';",
            )
            .await
            .unwrap();
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER refuse_admission BEFORE INSERT ON runtime_admission_requests
             BEGIN SELECT RAISE(ABORT, 'injected enqueue failure'); END;",
        )
        .await;
        let prepared = |orch: &Orchestrator| super::PreparedJob {
            launch_branch: None,
            resume_json: None,
            initial_input_is_operator: false,
            credential_access: cairn_core::credentials::CredentialAccess::PromptAllowed,
            login_account: None,
            job_id: "j".into(),
            project_id: "p".into(),
            run_id: "cold".into(),
            session_id: "s".into(),
            session_start: cairn_core::internal::backends::SessionStart::New {
                session_id: "s".into(),
            },
            prompt: "queued hello".into(),
            job_model: None,
            agent_config: None,
            artifact_schema_info: None,
            execution_id: Some("e".into()),
            turn_id: "t".into(),
            start_reason: cairn_core::models::TurnStartReason::FollowUp,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            launch_claim: Some(orch.claim_job_launch("j", "cold")),
        };
        let identity = || {
            Some(cairn_core_base::identity::UserIdentity {
                user_id: "u".into(),
                email: "u@example.com".into(),
                name: "U".into(),
                claude_auth: None,
                codex_auth: None,
                github_token: None,
            })
        };

        let mut failed = prepared(&orch);
        assert!(super::enqueue_or_start(&orch, &mut failed, identity()).is_err());
        assert!(
            failed.launch_claim.is_some(),
            "a launch whose admission row never became durable still holds its claim"
        );
        assert_eq!(orch.claimed_launch_run("j").as_deref(), Some("cold"));
        drop(failed);

        exclusive_ddl(&orch, "DROP TRIGGER refuse_admission").await;
        orch.db
            .local
            .execute("UPDATE turns SET run_id=NULL WHERE id='t'", ())
            .await
            .unwrap();
        let mut queued = prepared(&orch);
        assert!(!super::enqueue_or_start(&orch, &mut queued, identity()).unwrap());
        assert!(queued.launch_claim.is_none());
        assert_eq!(
            text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
            "cold",
            "the prepared turn is bound to its run from enqueue"
        );
        assert_eq!(
            text(&orch, "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests WHERE launch_key='ordinary:cold'").await,
            "1"
        );
    }

    fn roomy_gc() -> Arc<cairn_core::internal::agent_process::gc::WarmProcessGC> {
        Arc::new(
            cairn_core::internal::agent_process::gc::WarmProcessGC::with_probe(
                6,
                Arc::new(
                    cairn_core::internal::agent_process::memory::StubMemoryProbe::new(Some(
                        cairn_core::internal::agent_process::memory::SystemMemory {
                            total: 64 << 30,
                            available: 32 << 30,
                        },
                    )),
                ),
            ),
        )
    }

    async fn wait_until_started(orch: &Orchestrator, run: &str) {
        for _ in 0..500 {
            if orch.process_state.has_process(run) == Some(true) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} was never promoted by its own trigger");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn release_off_the_runtime_promotes_the_queue_head_without_the_sweep() {
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("ordinary-off-runtime-release.db", Some(roomy_gc())).await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        let releaser = orch.clone();
        let released = std::thread::spawn(move || {
            assert!(tokio::runtime::Handle::try_current().is_err());
            cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(
                &releaser, "cold",
            )
        })
        .join()
        .unwrap();
        assert!(released);

        wait_until_started(&orch, "r2").await;
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(request_state(&orch, "req").await.0, "released");
    }

    async fn lifecycle_fixture_with_gc(
        name: &str,
        warm_gc: Option<Arc<cairn_core::internal::agent_process::gc::WarmProcessGC>>,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        lifecycle_fixture_on(
            name,
            warm_gc,
            Some(cairn_core::internal::orchestrator::provider_test_key_store()),
            TestServicesBuilder::new(),
        )
        .await
    }

    async fn keyless_lifecycle_fixture(
        name: &str,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        lifecycle_fixture_on(name, None, None, TestServicesBuilder::new()).await
    }

    async fn lifecycle_fixture_on(
        name: &str,
        warm_gc: Option<Arc<cairn_core::internal::agent_process::gc::WarmProcessGC>>,
        credentials: Option<cairn_core::credentials::CredentialStore>,
        services: TestServicesBuilder,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        lifecycle_fixture_with_issue(
            name,
            warm_gc,
            credentials,
            services,
            ("I", None, None, None, 0),
        )
        .await
    }

    async fn lifecycle_fixture_with_issue(
        name: &str,
        warm_gc: Option<Arc<cairn_core::internal::agent_process::gc::WarmProcessGC>>,
        credentials: Option<cairn_core::credentials::CredentialStore>,
        services: TestServicesBuilder,
        issue: (&str, Option<&str>, Option<&str>, Option<&str>, i64),
    ) -> (
        Orchestrator,
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        let db = Arc::new(cairn_core_base::storage::migrated_test_db(name).await);
        let root = tempfile::tempdir().unwrap().keep();
        let repo = root.to_string_lossy().replace('\'', "''");
        db.execute_script(format!("\
            INSERT INTO workspaces(id,name,created_at,updated_at) VALUES('w','W',1,1);\
            INSERT INTO projects(id,workspace_id,name,key,repo_path,created_at,updated_at) VALUES('p','w','P','P','{repo}',1,1);\
        ")).await.unwrap();
        db.execute(
            "INSERT INTO issues(id,project_id,number,title,description,author_principal_json,appearance_snapshot_json,opening_text_is_operator,status,progress,attention,created_at,updated_at)
             VALUES('i','p',1,?1,?2,?3,?4,?5,'active','active','none',1,1)",
            issue,
        ).await.unwrap();
        db.execute_script(
            "\
            INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq) VALUES('e','r','i','p','running',1,1);\
            INSERT INTO jobs(id,execution_id,recipe_node_id,issue_id,project_id,node_name,uri_segment,status,current_session_id,created_at,updated_at) VALUES('j','e','builder','i','p','Builder','builder','running','s',1,1);\
            INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('s','j','claude','open',1,1,1);\
            INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,start_mode,created_at,updated_at) VALUES('cold','p','i','j','s','starting','resume',1,1);\
            INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at) VALUES('t','s','cold','j',1,'pending','resume',1,1);\
            INSERT INTO events(id,run_id,turn_id,sequence,event_type,data,timestamp,created_at) VALUES('ev','cold','t',1,'user','{\"eventType\":\"user\",\"content\":\"queued hello\",\"isError\":false}',1,1);\
            INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES('req','private-runtime','lane','ordinary:cold','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,1,'leased','ordinary-session-promoter',1,9999999999,1,1);"
        ).await.unwrap();
        let search = Arc::new(SearchIndex::open_or_create(root.join("search")).unwrap());
        let orch = crate::execution::armed(
            Orchestrator::builder(
                Arc::new(DbState::new(db.clone(), search)),
                Arc::new(services.build()),
                root.join("config"),
                cairn_core::surface_testing::surface_ports(),
            )
            .boot_at(0)
            .warm_gc(warm_gc)
            .provider_test_custody()
            .credential_store(credentials)
            .build(),
        );
        let request = cairn_core_base::storage::get_admission_request(&db, "req")
            .await
            .unwrap()
            .unwrap();
        let snapshot = cairn_core_base::storage::PreparedOrdinaryLaunch {
            launch_branch: None,
            resume_json: None,
            initial_input_is_operator: false,
 credential_prompt_allowed: true,
 login_account_id: None,
            request_id: "req".into(), job_id: "j".into(), run_id: "cold".into(), session_id: "s".into(), turn_id: "t".into(), execution_id: "e".into(), prompt: "queued hello".into(), reason: cairn_core::models::TurnStartReason::FollowUp,
            session_start: cairn_core_base::storage::PreparedSessionStart::New { session_id: "s".into() }, model: String::new(), agent_config: serde_json::Value::Null, output_schema: None,
            runtime_capability: serde_json::from_value(serde_json::json!({"class":"dedicated_process","lane":"lane","host_requirement":{"requirement":"resident_on","host_kind":"runner"},"claim":{"resident_process_units":1,"server_instance_key":null,"logical_stream_units":1,"estimated_memory_bytes":null},"supports_warm_reuse":true})).unwrap(),
            provider_account_id: None, identity_override: None, origin: cairn_core_base::storage::LaunchOrigin::Background, created_at: 1,
        };
        (orch, request, snapshot)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn deferred_supply_refusal_keeps_reloaded_addressed_input() {
        let (orch, request, mut snapshot) =
            keyless_lifecycle_fixture("ordinary-deferred-supply-context.db").await;
        let account = orch
            .add_account(
                cairn_core::credentials::ApiProvider::Anthropic,
                "Managed".into(),
                cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap()
            .id;
        let input =
            serde_json::json!({"cause":"addressed","message":"original-inline-input"}).to_string();
        snapshot.resume_json = Some(input.clone());
        snapshot.provider_account_id = Some(account.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        let db = orch.db.clone();
        let services = orch.services.clone();
        let config_dir = orch.config_dir.clone();
        let secrets = cairn_models::subscription::ModelHost::account_secrets(&orch).unwrap();
        drop(orch);
        let orch = crate::execution::armed(
            Orchestrator::builder(
                db,
                services,
                config_dir,
                cairn_core::surface_testing::surface_ports(),
            )
            .provider_secrets(secrets)
            .boot_at(0)
            .build(),
        );
        orch.record_account_health(
            &account,
            Vec::new(),
            Some(cairn_core::credentials::AccountBlock::Declared(
                4_102_444_800,
            )),
        )
        .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        let reloaded =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(reloaded.resume_json.as_deref(), Some(input.as_str()));
        let mut registration = None;
        let error = super::start_leased_inner(
            &orch,
            &super::OrdinaryLease::Private(request),
            reloaded,
            None,
            &mut registration,
        )
        .unwrap_err();
        assert!(error.contains("no longer available"), "{error}");
        let held = cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Resume
        );
        assert_eq!(held.resume_json.as_deref(), Some(input.as_str()));
        assert!(held.retry_not_before.is_some());
        assert_ne!(held.boundary_source, "queue");
        assert_ne!(orch.process_state.has_process("cold"), Some(true));
    }

    async fn hold_after_last_account_removed(
        name: &str,
        reason: cairn_core::models::TurnStartReason,
        pinned_model: bool,
    ) -> (
        Orchestrator,
        cairn_attention::wakes::provider_limits::ProviderLimitHold,
    ) {
        let (orch, request, mut snapshot) = keyless_lifecycle_fixture(name).await;
        if pinned_model {
            orch.db
                .local
                .execute(
                    "UPDATE jobs SET agent_config_id='builder', model='opus' WHERE id='j'",
                    (),
                )
                .await
                .unwrap();
        }
        let account = orch
            .add_account(
                cairn_core::credentials::ApiProvider::Anthropic,
                "Managed".into(),
                cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap()
            .id;
        snapshot.reason = reason;
        snapshot.provider_account_id = Some(account.clone());
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        orch.remove_account(&account).unwrap();
        let prepared =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        orch.db
            .local
            .execute_script(
                r#"
                INSERT INTO queued_messages(id, job_id, content, delivery, created_at, delivered_at)
                  VALUES('supply-input','j','retain across supply hold','queue',1,2);
                INSERT INTO events(id, run_id, session_id, turn_id, sequence, timestamp, event_type, data, created_at)
                  VALUES('supply-event','cold','s','t',2,2,'user',
                         '{"queuedMessageId":"supply-input","raw":{"continuation_queue_claim":true}}',2);
                "#,
            )
            .await
            .unwrap();
        orch.db
            .local
            .write(|conn| {
                Box::pin(async move {
                    cairn_db::storage::skyline_watermarks::record_event_insert(
                        conn,
                        "supply-event",
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        let error = super::start_leased(&orch, super::OrdinaryLease::Private(request), prepared)
            .unwrap_err();
        assert!(error.contains("no longer available"), "{error}");
        assert_ne!(orch.process_state.has_process("cold"), Some(true));
        assert!(
            cairn_core::internal::orchestrator::wakes::settle_supply_held_start(
                &orch,
                &orch.db.local,
                "j",
                &error
            )
            .await
            .unwrap(),
            "an empty provider holds the launch"
        );
        let held = cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .unwrap();
        assert_ne!(held.boundary_source, "queue");
        assert!(held.retry_not_before.is_none());
        let observed = held.observed_text.clone().unwrap_or_default();
        assert!(
            observed.contains(&account) && observed.contains("No Claude account remains"),
            "{observed}"
        );
        (orch, held)
    }

    async fn supply_pass(orch: &Orchestrator) {
        cairn_core::internal::orchestrator::wakes::release_holds_on_supply_change(
            orch,
            chrono::Utc::now().timestamp(),
        )
        .await;
    }

    async fn hold_standing(orch: &Orchestrator, hold_id: &str) -> (String, i64, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT state, launch_attempts, observed_text FROM provider_limit_holds WHERE id=?1",
                (hold_id.to_string(),),
                |row| Ok((row.text(0)?, row.i64(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn assert_released(orch: &Orchestrator, hold_id: &str) {
        let (state, attempts, _) = hold_standing(orch, hold_id).await;
        assert!(state != "active" || attempts > 0, "{state} {attempts}");
    }

    async fn assert_held_until_an_account_is_added(
        orch: &Orchestrator,
        held: &cairn_attention::wakes::provider_limits::ProviderLimitHold,
    ) {
        supply_pass(orch).await;
        assert_eq!(
            hold_standing(orch, &held.id).await,
            ("active".to_string(), 0, held.observed_text.clone()),
            "no account was added, so the hold stays"
        );
        orch.add_account(
            cairn_core::credentials::ApiProvider::Anthropic,
            "Fresh".into(),
            cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap();
        supply_pass(orch).await;
        assert_released(orch, &held.id).await;
    }

    async fn queued_api_key_launch_holds_when_its_key_leaves(
        name: &str,
        api_provider: cairn_core::credentials::ApiProvider,
        model: &str,
        cure: &str,
    ) {
        let (orch, request, mut snapshot) = keyless_lifecycle_fixture(name).await;
        let key = |label: &str| {
            orch.add_account(
                api_provider,
                label.into(),
                cairn_core::credentials::ProviderAuth::ApiKey {
                    value: format!("{label}-key"),
                },
                None,
            )
            .unwrap()
            .id
        };
        let account = key("Queued");
        snapshot.reason = cairn_core::models::TurnStartReason::FollowUp;
        snapshot.model = model.to_string();
        snapshot.provider_account_id = None;
        snapshot.identity_override = None;
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        orch.remove_account(&account).unwrap();
        let prepared =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        assert_eq!(prepared.provider_account_id, None);
        let mut registration = None;
        let error = super::start_leased_inner(
            &orch,
            &super::OrdinaryLease::Private(request),
            prepared,
            None,
            &mut registration,
        )
        .unwrap_err();
        assert_eq!(error, cure);
        assert_ne!(orch.process_state.has_process("cold"), Some(true));
        assert!(
            cairn_core::internal::orchestrator::wakes::settle_supply_held_start(
                &orch,
                &orch.db.local,
                "j",
                &error
            )
            .await
            .unwrap()
        );
        let held = cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Resume
        );
        assert!(held.retry_not_before.is_none());
        supply_pass(&orch).await;
        assert_eq!(hold_standing(&orch, &held.id).await.0, "active");
        key("Restored");
        supply_pass(&orch).await;
        assert_released(&orch, &held.id).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_claude_launch_on_a_removed_api_key_holds_until_one_is_added() {
        queued_api_key_launch_holds_when_its_key_leaves(
            "ordinary-queued-claude-key-removed.db",
            cairn_core::credentials::ApiProvider::Anthropic,
            "opus",
            cairn_core::internal::backends::claude::NO_CLAUDE_CREDENTIAL,
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_queued_codex_launch_on_a_removed_api_key_holds_until_one_is_added() {
        queued_api_key_launch_holds_when_its_key_leaves(
            "ordinary-queued-codex-key-removed.db",
            cairn_core::credentials::ApiProvider::OpenAI,
            "gpt-5.4",
            cairn_core::internal::backends::codex::NO_CODEX_CREDENTIAL,
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_whose_last_account_left_the_queue_holds_until_one_is_added() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed.db",
            cairn_core::models::TurnStartReason::FollowUp,
            false,
        )
        .await;
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Resume
        );
        assert!(orch
            .db
            .local
            .query_opt_text(
                "SELECT id FROM queued_messages WHERE id='supply-input' AND delivered_at IS NULL
                 AND NOT EXISTS (SELECT 1 FROM events WHERE id='supply-event')",
                (),
            )
            .await
            .unwrap()
            .is_some());
        orch.db.local.execute_script(
            "UPDATE jobs SET model='opus' WHERE id='j';
             INSERT INTO runs(id, project_id, issue_id, job_id, session_id, status, start_mode, started_at, created_at, updated_at)
               VALUES('prior','p','i','j','s','exited','fresh',1,1,1);
             INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, start_reason, started_at, created_at, updated_at)
               VALUES('prior-turn','s','prior','j',0,'complete','initial',1,1,1);
             UPDATE turns SET predecessor_id='prior-turn' WHERE id='t';",
        ).await.unwrap();
        orch.run_bearers.mark_callback_socket_live();
        seed_builder_execution_snapshot(&orch).await;
        let stdin: Arc<Mutex<Vec<u8>>> = Arc::default();
        let captured = stdin.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || {
                    Box::new(super::super::lifecycle::testing::RegisteringBackend(
                        captured.clone(),
                    ))
                },
            );
        assert_held_until_an_account_is_added(&orch, &held).await;
        assert_queued_input_delivered_once(&stdin, "retain across supply hold").await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_pinned_cold_start_whose_last_account_left_holds_until_one_is_added() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed-pinned.db",
            cairn_core::models::TurnStartReason::Initial,
            true,
        )
        .await;
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Launch
        );
        assert_held_until_an_account_is_added(&orch, &held).await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_cold_start_that_selection_cannot_place_releases_to_report_it() {
        let (orch, held) = hold_after_last_account_removed(
            "ordinary-last-account-removed-unplaced.db",
            cairn_core::models::TurnStartReason::Initial,
            false,
        )
        .await;
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Launch
        );
        supply_pass(&orch).await;
        assert_released(&orch, &held.id).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn prepared_standalone_initial_launch_survives_admission_waits() {
        use cairn_core_base::storage::{self, LaunchOrigin};
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};

        for pool_drift in [false, true] {
            let (mut orch, lease, mut snapshot) = lifecycle_fixture(if pool_drift {
                "ordinary-standalone-pool.db"
            } else {
                "ordinary-standalone-cli.db"
            })
            .await;
            let db = orch.db.local.clone();
            db.execute_script(
                "UPDATE jobs SET recipe_node_id=NULL, current_turn_id='t' WHERE id='j';
                 UPDATE turns SET start_reason='initial' WHERE id='t';",
            )
            .await
            .unwrap();
            snapshot.reason = cairn_core::models::TurnStartReason::Initial;
            snapshot.origin = LaunchOrigin::Operator;
            snapshot.output_schema = Some(
                serde_json::to_value(cairn_core::models::OutputSchemaInfo {
                    schema: cairn_core::models::OutputSchema::Preset("return".into()),
                    artifact_name: Some("return".into()),
                    confirm_policy: cairn_core::models::ConfirmPolicy::default(),
                    tool_name: None,
                    description: None,
                })
                .unwrap(),
            );
            if pool_drift {
                snapshot.runtime_capability.pool_replacements = super::MAX_POOL_REPLACEMENTS;
            }
            storage::persist_prepared_ordinary_launch(&db, snapshot.clone())
                .await
                .unwrap();

            let root = tempfile::tempdir().unwrap();
            let tool = installed_release(&CLAUDE, root.path(), "exit 0");
            if !pool_drift {
                let current = tool.root().join("current.json");
                let mut manifest: serde_json::Value =
                    serde_json::from_slice(&std::fs::read(&current).unwrap()).unwrap();
                manifest["integration"] = serde_json::json!(CLAUDE.integration + 1);
                std::fs::write(current, serde_json::to_vec(&manifest).unwrap()).unwrap();
                assert!(tool.integration_update_reason().is_some());
            }
            let mut runtime = orch.models_runtime().clone();
            runtime.managed.claude = Arc::new(tool);
            orch.set_models_runtime_for_test(runtime);
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = starts.clone();
            let _backend = cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
            orch.run_bearers.mark_callback_socket_live();
            set_ceiling(&orch, 1);
            let starter = orch.clone();
            let start_lease = lease.clone();
            let prepared = snapshot.clone();
            let held = tokio::task::spawn_blocking(move || {
                if pool_drift {
                    let lock = starter.job_launch_lock("j");
                    super::readmit(
                        &starter,
                        &starter.db.local,
                        &start_lease,
                        &prepared,
                        "codex",
                        cairn_core::internal::backends::OrdinaryPlacement {
                            server_instance_key: None,
                            pool_ineligible_reason: None,
                        },
                        lock.lock().unwrap(),
                    )
                } else {
                    super::start_leased(
                        &starter,
                        super::OrdinaryLease::Private(start_lease),
                        prepared,
                    )
                }
            })
            .await
            .unwrap();
            assert_eq!(held, Ok(false));
            promote_and_settle(&orch);
            let parked = storage::get_admission_request(&db, "req")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(parked.state, "queued");
            assert!(parked.lease_owner.is_none());
            assert_eq!(parked.enqueue_seq, lease.enqueue_seq);
            assert_eq!(parked.lease_generation, lease.lease_generation);
            assert_eq!(started(&starts), 0);
            assert_eq!(
                text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                "pending"
            );
            let prepared = storage::get_prepared_ordinary_launch(&db, "req")
                .await
                .unwrap()
                .unwrap();
            assert_eq!(prepared.run_id, snapshot.run_id);
            assert_eq!(prepared.turn_id, snapshot.turn_id);
            assert_eq!(prepared.prompt, snapshot.prompt);
            assert_eq!(prepared.output_schema, snapshot.output_schema);
            assert!(
                storage::prepared_launch_wait_reason(&db, super::WORKSPACE, "cold")
                    .await
                    .unwrap()
                    .is_some()
            );

            if pool_drift {
                let continuing = orch.clone();
                let run = tokio::task::spawn_blocking(move || {
                    cairn_core::execution::jobs::continue_job_impl(
                        cairn_core::execution::jobs::WakeCause::Operator,
                        &continuing,
                        "j",
                        None,
                        None,
                        None,
                    )
                })
                .await
                .unwrap()
                .unwrap();
                assert_eq!(run.id, "cold");
                let prepared = storage::get_prepared_ordinary_launch(&db, "req")
                    .await
                    .unwrap()
                    .unwrap();
                assert_eq!(prepared.runtime_capability.pool_replacements, 0);
            } else {
                installed_release(&CLAUDE, root.path(), "exit 0");
            }
            promote_until_started(&orch, "cold").await;
            promote_and_settle(&orch);
            assert_eq!(started(&starts), 1);
            assert_eq!(
                text(&orch, "SELECT state FROM turns WHERE id='t'").await,
                "running"
            );
            assert_eq!(
                text(
                    &orch,
                    "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='j'"
                )
                .await,
                "1"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_cli_only_initial_job_starts_once_after_its_managed_update() {
        use cairn_core::internal::effects::executor::{EffectExecutor, Workload};
        use cairn_core::internal::effects::types::EffectResult;
        use cairn_core_base::jj::tests::{init_project, jj_bin};
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};

        struct StartReadyJobs;

        impl EffectExecutor for StartReadyJobs {
            fn execute<'a>(
                &'a self,
                orch: &'a Orchestrator,
                workload: Workload,
            ) -> cairn_platform::stack::BoxFuture<'a, Result<Option<EffectResult>, String>>
            {
                Box::pin(async move {
                    let Workload::AgentJobs { jobs, .. } = workload else {
                        panic!("expected an agent launch");
                    };
                    assert_eq!(jobs.len(), 1);
                    assert_eq!(jobs[0].id, "j");
                    let orch = orch.clone();
                    tokio::task::spawn_blocking(move || -> Result<Option<EffectResult>, String> {
                        let prepared = super::super::lifecycle::testing::prepared(
                            cairn_core::execution::jobs::prepare_job(
                                &orch,
                                "j",
                                &Default::default(),
                            )?,
                        );
                        assert_eq!(
                            prepared.start_reason,
                            cairn_core::models::TurnStartReason::Initial
                        );
                        cairn_core::execution::jobs::start_prepared_job_session(
                            &orch, *prepared, None,
                        )?;
                        Ok(None)
                    })
                    .await
                    .unwrap()
                    .map_err(|error| panic!("released CLI launch failed during dispatch: {error}"))
                })
            }
        }

        assert!(
            jj_bin().is_some(),
            "the ordinary preparation path requires jj"
        );
        let (mut orch, _, _) = lifecycle_fixture_on(
            "ordinary-managed-initial.db",
            None,
            None,
            TestServicesBuilder::new().with_git(cairn_core_base::services::RealGitClient),
        )
        .await;
        let repo = text(&orch, "SELECT repo_path FROM projects WHERE id='p'").await;
        init_project(std::path::Path::new(&repo));
        let db = orch.db.local.clone();
        db.execute_script(
            "DELETE FROM runtime_admission_requests WHERE request_id='req';
             UPDATE jobs SET current_session_id=NULL, current_turn_id=NULL,
                 agent_config_id='builder' WHERE id='j';
             DELETE FROM events WHERE id='ev';
             DELETE FROM turns WHERE id='t';
             DELETE FROM runs WHERE id='cold';
             DELETE FROM sessions WHERE id='s';",
        )
        .await
        .unwrap();
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "Fixture", "trigger": "manual",
                "nodes": [
                    {"id":"trigger","name":"Manual","nodeType":"trigger","position":{"x":0,"y":0}},
                    {"id":"builder","name":"Builder","nodeType":"agent","position":{"x":0,"y":1}}
                ],
                "edges": [{
                    "id":"start-builder","edgeType":"control",
                    "sourceNodeId":"trigger","sourceHandle":"control-out",
                    "targetNodeId":"builder","targetHandle":"control-in"
                }]
            },
            "agents": {"builder": {"id":"builder","name":"Builder","description":"",
                "prompt":"Run the fixture.","models":["claude/opus"],"fence":"ask"}},
            "skills": {}, "tools": {},
            "triggerContext": {"projectId":"p","issueId":"i","triggerType":"manual"},
            "createdAt": 0
        });
        db.execute(
            "UPDATE executions SET snapshot=?1 WHERE id='e'",
            (snapshot.to_string(),),
        )
        .await
        .unwrap();

        let root = tempfile::tempdir().unwrap();
        let tool = installed_release(&CLAUDE, root.path(), "exit 0");
        let current = tool.root().join("current.json");
        let mut manifest: serde_json::Value =
            serde_json::from_slice(&std::fs::read(&current).unwrap()).unwrap();
        manifest["integration"] = serde_json::json!(CLAUDE.integration + 1);
        std::fs::write(&current, serde_json::to_vec(&manifest).unwrap()).unwrap();
        assert!(tool.integration_update_reason().is_some());
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.claude = Arc::new(tool);
        orch.set_models_runtime_for_test(runtime);
        orch.update_settings(cairn_core::models::UpdateSettings {
            enabled_providers: Some(vec!["claude".into()]),
            ..Default::default()
        })
        .unwrap();
        orch.add_account(
            cairn_core::credentials::ApiProvider::Anthropic,
            "Fixture".into(),
            cairn_core::credentials::ProviderAuth::ApiKey {
                value: "sk-ant-hold-fixture".into(),
            },
            None,
        )
        .unwrap();
        assert!(orch.set_executor(Arc::new(StartReadyJobs)).is_ok());
        orch.run_bearers.mark_callback_socket_live();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        let preparing = orch.clone();
        let error = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::prepare_job(&preparing, "j", &Default::default())
                .err()
                .expect("CLI is updating")
        })
        .await
        .unwrap();
        cairn_core::execution::jobs::mark_job_start_failed(&orch, &db, "j", &error, true).await;
        let held = cairn_attention::wakes::provider_limits::active_supply_hold(&db, "j")
            .await
            .unwrap()
            .unwrap_or_else(|| panic!("selection did not persist a Launch hold: {error}"));
        assert_eq!(
            held.kind,
            cairn_attention::wakes::provider_limits::HoldKind::Launch
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j'").await,
            "pending"
        );
        supply_pass(&orch).await;
        assert_eq!(hold_standing(&orch, &held.id).await.0, "active");
        assert_eq!(started(&starts), 0);

        installed_release(&CLAUDE, root.path(), "exit 0");
        assert!(orch.models_runtime().managed.claude.installed().is_some());
        supply_pass(&orch).await;
        assert_eq!(hold_standing(&orch, &held.id).await.0, "resolved");
        for _ in 0..500 {
            if started(&starts) > 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        settle(&orch).await;
        if started(&starts) != 1 {
            let standing = text(&orch, "SELECT status || ':' || hold_standing || ':' || COALESCE(current_turn_id, 'no turn') FROM jobs WHERE id='j'").await;
            let advancement =
                cairn_core::execution::advancement::advance_execution_with_actions(&orch, "e")
                    .await
                    .map(|jobs| jobs.into_iter().map(|job| job.id).collect::<Vec<_>>());
            panic!("expected one start; job standing: {standing}; advancement: {advancement:?}");
        }
        supply_pass(&orch).await;
        settle(&orch).await;
        assert_eq!(started(&starts), 1);
    }

    struct StartOrHold(Arc<std::sync::atomic::AtomicUsize>);

    impl cairn_core::internal::effects::executor::EffectExecutor for StartOrHold {
        fn execute<'a>(
            &'a self,
            orch: &'a Orchestrator,
            workload: cairn_core::internal::effects::executor::Workload,
        ) -> cairn_platform::stack::BoxFuture<
            'a,
            Result<Option<cairn_core::internal::effects::types::EffectResult>, String>,
        > {
            Box::pin(async move {
                let cairn_core::internal::effects::executor::Workload::AgentJobs { jobs, .. } =
                    workload
                else {
                    panic!("expected an agent launch");
                };
                assert_eq!(
                    jobs.iter().map(|job| job.id.as_str()).collect::<Vec<_>>(),
                    ["j"]
                );
                self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || match cairn_core::execution::jobs::prepare_job(
                    &orch,
                    "j",
                    &Default::default(),
                )? {
                    cairn_core::execution::jobs::JobPreparation::HeldForSeat => Ok(None),
                    prepared => cairn_core::execution::jobs::start_prepared_job_session(
                        &orch,
                        *super::super::lifecycle::testing::prepared(prepared),
                        None,
                    )
                    .map(|_| None),
                })
                .await
                .unwrap()
            })
        }
    }

    fn week(used: f64, observed_at: i64) -> cairn_models::types::usage::ProviderUsageSnapshot {
        use cairn_models::types::usage::{ProviderUsageScope, ProviderUsageWindow};
        cairn_models::types::usage::ProviderUsageSnapshot {
            backend: "claude".into(),
            captured_at: observed_at,
            windows: vec![ProviderUsageWindow {
                id: "weekly_all".into(),
                label: "Week".into(),
                scope: ProviderUsageScope::Weekly,
                scope_target: None,
                used_percent: used,
                remaining_percent: 100.0 - used,
                resets_at: Some(chrono::Utc::now().timestamp() + 84 * 3_600),
                reset_at_text: None,
                window_duration_mins: None,
            }],
            ..Default::default()
        }
    }

    fn add_max(orch: &Orchestrator, label: &str) -> String {
        orch.add_account(
            cairn_core::credentials::ApiProvider::Anthropic,
            label.into(),
            cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
            None,
        )
        .unwrap()
        .id
    }

    fn queue_caps(orch: &Orchestrator, seats: i32) {
        orch.store_settings_unchecked_for_test(cairn_core::models::UpdateSettings {
            max_concurrent_executions: Some(seats),
            ..Default::default()
        });
    }

    async fn number(orch: &Orchestrator, sql: &str) -> i64 {
        orch.db
            .local
            .query_opt_i64(sql.to_string(), ())
            .await
            .unwrap()
            .unwrap()
    }

    async fn paced_report(name: &str) -> (Orchestrator, String, tempfile::TempDir) {
        use cairn_core::models::{ExecutionSnapshot, RecipeFile, RecipeSnapshot};
        use cairn_core_base::jj::tests::{init_project, jj_bin};
        use cairn_models::managed::{claude::CLAUDE, testing::installed_release};

        assert!(
            jj_bin().is_some(),
            "the ordinary preparation path requires jj"
        );
        let (mut orch, _, _) = lifecycle_fixture_on(
            name,
            None,
            None,
            TestServicesBuilder::new()
                .with_git(cairn_core_base::services::RealGitClient)
                .with_clock(cairn_core_base::services::RealClock),
        )
        .await;
        let repo = text(&orch, "SELECT repo_path FROM projects WHERE id='p'").await;
        init_project(std::path::Path::new(&repo));
        let recipe = RecipeFile::from_yaml(include_str!(
            "../../../../../cairn-domain/tests/fixtures/legacy-recipes/report.yaml"
        ))
        .unwrap()
        .into_recipe(None, Some("p".into()));
        let agent = recipe
            .nodes
            .iter()
            .find(|node| node.node_type == cairn_core::models::RecipeNodeType::Agent)
            .unwrap()
            .id
            .clone();
        let mut snapshot = serde_json::to_value(ExecutionSnapshot::new(
            RecipeSnapshot {
                id: recipe.id.clone(),
                name: recipe.name.clone(),
                description: recipe.description.clone(),
                trigger: recipe.trigger.clone(),
                nodes: recipe.nodes.clone(),
                edges: recipe.edges.clone(),
            },
            Default::default(),
            Default::default(),
            cairn_core::models::TriggerContext {
                issue_id: Some("i".into()),
                project_id: "p".into(),
                trigger_type: cairn_core::models::TriggerType::Manual,
                event_payload: None,
                initiated_via: None,
            },
        ))
        .unwrap();
        snapshot["agents"] = serde_json::json!({"builder": {"id":"builder","name":"Builder",
                "description":"","prompt":"Run the fixture.","models":["claude/opus"],"fence":"ask"}});
        let db = orch.db.local.clone();
        db.execute_script(format!(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE jobs SET current_session_id=NULL, current_turn_id=NULL, status='pending',
                     agent_config_id='builder', recipe_node_id='{agent}' WHERE id='j';
                 DELETE FROM events WHERE id='ev';
                 DELETE FROM turns WHERE id='t';
                 DELETE FROM runs WHERE id='cold';
                 DELETE FROM sessions WHERE id='s';
                 INSERT INTO issues(id,project_id,number,title,status,created_at,updated_at)
                   VALUES('i-busy','p',2,'I','active',1,1);
                 INSERT INTO executions(id,recipe_id,issue_id,project_id,status,started_at,seq)
                   VALUES('busy','r','i-busy','p','running',1,1);
                 INSERT INTO jobs(id,execution_id,project_id,status,recipe_node_id,created_at,updated_at)
                   VALUES('j-busy','busy','p','running','a',1,1);
                 INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
                   VALUES('s-busy','j-busy','claude','open',1,1,1);
                 INSERT INTO runs(id,job_id,session_id,status,created_at,updated_at)
                   VALUES('r-busy','j-busy','s-busy','live',1,1);
                 INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
                   VALUES('t-busy','s-busy','r-busy','j-busy',1,'running','initial',1,1);
                 UPDATE jobs SET current_turn_id='t-busy', current_session_id='s-busy' WHERE id='j-busy';"
            ))
            .await
            .unwrap();
        db.execute(
            "UPDATE executions SET snapshot=?1 WHERE id='e'",
            (snapshot.to_string(),),
        )
        .await
        .unwrap();

        let root = tempfile::tempdir().unwrap();
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.claude = Arc::new(installed_release(&CLAUDE, root.path(), "exit 0"));
        orch.set_models_runtime_for_test(runtime);
        orch.update_settings(cairn_core::models::UpdateSettings {
            enabled_providers: Some(vec!["claude".into()]),
            ..Default::default()
        })
        .unwrap();
        queue_caps(&orch, 1);
        let now = chrono::Utc::now().timestamp();
        let first = add_max(&orch, "First");
        orch.apply_captured_account_usage(&first, week(10.0, now - 7_200))
            .unwrap();
        (orch, first, root)
    }

    async fn assert_waits_without_a_run(orch: &Orchestrator, case: &str) {
        for table in [
            "runs WHERE job_id='j'",
            "turns WHERE job_id='j'",
            "events",
            "operator_notifications",
        ] {
            assert_eq!(
                number(orch, &format!("SELECT COUNT(*) FROM {table}")).await,
                0,
                "{case}: {table}"
            );
        }
        assert_eq!(
            text(orch, "SELECT status FROM jobs WHERE id='j'").await,
            "pending",
            "{case}"
        );
        let hold = cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .expect("held for a seat");
        assert_eq!(hold.boundary_source, "queue", "{case}");
        assert_eq!(hold.observed_text.as_deref(), Some("Queued"), "{case}");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_paced_start_with_no_account_to_run_on_is_held_before_a_run_exists() {
        let (orch, account, _root) = paced_report("ordinary-paced-unroutable.db").await;
        let db = orch.db.local.clone();
        cairn_core::execution::queue::testing::seed_stored_status(&db).await;
        cairn_core::execution::queue::read(&orch).await.unwrap();
        for case in ["stale", "unroutable", "unselectable"] {
            db.execute_script(format!(
                "UPDATE run_queue SET paced_grant='{{\"id\":\"g-{case}\",\"grantedAt\":1}}',
                   paced_note=NULL, paced_note_at=NULL WHERE execution_id='e';"
            ))
            .await
            .unwrap();
            if case == "unroutable" {
                orch.record_account_health(
                    &account,
                    Vec::new(),
                    Some(cairn_core::credentials::AccountBlock::Declared(
                        4_102_444_800,
                    )),
                )
                .unwrap();
            }
            if case == "unselectable" {
                db.execute("UPDATE jobs SET selection=NULL WHERE id='j'", ())
                    .await
                    .unwrap();
            }
            assert_eq!(
                number(
                    &orch,
                    "SELECT COUNT(*) FROM jobs WHERE id='j' AND selection IS NOT NULL"
                )
                .await,
                i64::from(case == "unroutable"),
                "{case}: which refusal is met"
            );
            let preparing = orch.clone();
            let held = tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::prepare_job(&preparing, "j", &Default::default()).map(
                    |prepared| {
                        matches!(
                            prepared,
                            cairn_core::execution::jobs::JobPreparation::HeldForSeat
                        )
                    },
                )
            })
            .await
            .unwrap();
            assert_eq!(held, Ok(true), "{case}");
            assert_waits_without_a_run(&orch, case).await;
            assert_eq!(
                number(
                    &orch,
                    "SELECT COUNT(*) FROM run_queue WHERE execution_id='e'
                        AND paced_grant IS NULL AND paced_note IS NOT NULL"
                )
                .await,
                1,
                "{case}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(jj)]
    async fn a_refused_paced_start_leaves_no_run_and_starts_once_when_admitted() {
        for way in ["reading", "another-account", "seat"] {
            let (orch, first, _root) = paced_report(&format!("ordinary-paced-{way}.db")).await;
            let db = orch.db.local.clone();
            let now = chrono::Utc::now().timestamp();
            let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            assert!(orch
                .set_executor(Arc::new(StartOrHold(attempts.clone())))
                .is_ok());
            orch.run_bearers.mark_callback_socket_live();
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = starts.clone();
            let _backend = cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
            cairn_attention::wakes::provider_limits::arm_queue_hold(
                &db,
                "j",
                cairn_attention::wakes::provider_limits::HoldKind::Launch,
                None,
                now,
            )
            .await
            .unwrap();
            cairn_core::execution::queue::testing::seed_stored_status(&db).await;

            for _ in 0..4 {
                cairn_core::execution::queue::settle(&orch).await.unwrap();
            }
            assert_eq!(started(&attempts), 1, "{way}: one attempt inside the delay");
            assert_eq!(started(&starts), 0, "{way}");
            assert_waits_without_a_run(&orch, way).await;
            assert!(text(
                &orch,
                "SELECT paced_note FROM run_queue WHERE execution_id='e'"
            )
            .await
            .ends_with("minutes old"));
            assert_eq!(
                number(
                    &orch,
                    "SELECT COUNT(*) FROM sessions WHERE job_id='j' AND account_id IS NOT NULL"
                )
                .await,
                0,
                "{way}: the seated start chooses again"
            );
            assert_eq!(
                text(&orch, "SELECT json_extract(selection,'$.chosen.model') || ':' || (json_extract(selection,'$.account.id') IS NULL) FROM jobs WHERE id='j'").await,
                "opus:1"
            );

            let expected = match way {
                "reading" => {
                    orch.apply_captured_account_usage(
                        &first,
                        week(10.0, chrono::Utc::now().timestamp()),
                    )
                    .unwrap();
                    first
                }
                "another-account" => {
                    let second = add_max(&orch, "Second");
                    orch.edit_provider_metadata(|metadata| {
                        for account in &mut metadata.accounts {
                            account.sort_order = i32::from(account.id != second);
                        }
                        Ok(((), true))
                    })
                    .unwrap();
                    let at = chrono::Utc::now().timestamp();
                    orch.apply_captured_account_usage(&second, week(10.0, at))
                        .unwrap();
                    orch.apply_captured_account_usage(&first, week(70.0, at))
                        .unwrap();
                    second
                }
                _ => {
                    queue_caps(&orch, 2);
                    cairn_core::execution::queue::settle(&orch).await.unwrap();
                    first
                }
            };
            let mut turn = None;
            for _ in 0..1_500 {
                turn = db
                    .query_opt_text(
                        "SELECT id FROM turns WHERE job_id='j' AND state='running'",
                        (),
                    )
                    .await
                    .unwrap();
                if turn.is_some() {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
            let Some(turn) = turn else {
                panic!(
                    "{way}: the turn never ran after {} attempts; note {}; expected account {expected}; selection {}",
                    started(&attempts),
                    text(&orch, "SELECT COALESCE(paced_note,'none') || ' grant ' || COALESCE(paced_grant,'none') FROM run_queue WHERE execution_id='e'").await,
                    text(&orch, "SELECT selection FROM jobs WHERE id='j'").await,
                );
            };
            settle(&orch).await;
            assert_eq!(started(&attempts), 2, "{way}");
            assert_eq!(started(&starts), 1, "{way}");
            assert_eq!(
                text(&orch, "SELECT account_id FROM sessions WHERE job_id='j'").await,
                expected,
                "{way}"
            );
            assert_eq!(
                number(
                    &orch,
                    "SELECT COUNT(*) FROM events WHERE event_type='user:launch'"
                )
                .await,
                1,
                "{way}"
            );
            assert_eq!(
                number(
                    &orch,
                    "SELECT COUNT(*) FROM events WHERE event_type='system:error'"
                )
                .await,
                0,
                "{way}"
            );
            assert_eq!(
                number(&orch, "SELECT COUNT(*) FROM runs WHERE job_id='j'").await,
                1,
                "{way}"
            );
            let stamped = db
                .query_opt_text(
                    "SELECT paced_grant_id FROM turns WHERE id=?1",
                    (turn.clone(),),
                )
                .await
                .unwrap();
            if way == "seat" {
                assert_eq!(stamped, None);
                continue;
            }
            assert_eq!(
                stamped,
                db.query_opt_text(
                    "SELECT json_extract(paced_grant,'$.id') FROM run_queue WHERE execution_id='e'",
                    ()
                )
                .await
                .unwrap()
            );
            assert!(stamped.is_some(), "{way}: the turn runs on the paced grant");

            db.execute_script(format!(
                "INSERT INTO jobs(id,execution_id,project_id,status,parent_job_id,created_at,updated_at)
                   VALUES('j-task','e','p','pending','j',2,2);
                 INSERT INTO delegated_packets(execution_id,id,seq,parent_job_id,parent_turn_id,result_artifact_job_id,status,spec,created_at)
                   VALUES('e','pk',0,'j','{turn}','j-task','materialized','{{}}',2);"
            ))
            .await
            .unwrap();
            assert_eq!(
                cairn_core::internal::orchestrator::wakes::queue_job_refusal(&orch, &db, "j-task")
                    .await
                    .unwrap(),
                None,
                "{way}: a task the paced turn filed is admitted with it"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_launch_parked_before_its_last_check_keeps_the_grant_that_never_refused_it() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-paced-parked.db").await;
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place,membership_id,parked_at,paced_grant)
                 VALUES('e','i',1,1,0,'m',1,'{\"id\":\"g\",\"grantedAt\":1}')",
                (),
            )
            .await
            .unwrap();
        let started = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
            })
            .await
            .unwrap()
        };
        assert_eq!(started, Ok(false));
        assert_eq!(request_state(&orch, "req").await.0, "queued");
        orch.db
            .local
            .execute("UPDATE run_queue SET parked_at=NULL", ())
            .await
            .unwrap();
        let now = chrono::Utc::now().timestamp();
        let leased = cairn_core_base::storage::lease_next_admission(
            &orch.db.local,
            "private-runtime",
            "lane",
            "owner",
            now,
            now + 300,
        )
        .await
        .unwrap();
        assert_eq!(leased.map(|lease| lease.request_id).as_deref(), Some("req"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_urgent_launch_is_refused_and_not_leased_again_while_its_execution_is_batched() {
        let (orch, request, mut snapshot) = lifecycle_fixture("ordinary-batched-urgent.db").await;
        snapshot.origin = cairn_core_base::storage::LaunchOrigin::Operator;
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        orch.db
            .local
            .execute_script(
                "INSERT INTO merge_requests(id,job_id,project_id,issue_id,title,source_branch,target_branch,head_sha,opened_at,updated_at)
                   VALUES('mr','j','p','i','PR','agent/e','main','h1',1,1);
                 INSERT INTO batch_merge_members(id,project_id,merge_request_id,execution_id,job_id,head_sha,merge_method,
                     actor_kind,surface,notification_destination,enrolled_at,updated_at)
                   VALUES('m','p','mr','e','j','h1','squash','agent','test','armer',1,1);",
            )
            .await
            .unwrap();
        let started = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
            })
            .await
            .unwrap()
        };
        assert_eq!(started, Ok(false));
        assert_eq!(request_state(&orch, "req").await.0, "queued");
        let lease = || async {
            let now = chrono::Utc::now().timestamp();
            cairn_core_base::storage::lease_next_admission(
                &orch.db.local,
                "private-runtime",
                "lane",
                "owner",
                now,
                now + 300,
            )
            .await
            .unwrap()
            .map(|lease| lease.request_id)
        };
        assert_eq!(lease().await, None, "the lane does not spin on it");
        orch.db
            .local
            .execute("UPDATE batch_merge_members SET status='rebasing'", ())
            .await
            .unwrap();
        assert_eq!(lease().await.as_deref(), Some("req"));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_paced_launch_refused_at_its_last_check_goes_back_to_the_queue_unharmed() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-paced-last-check.db").await;
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        orch.db
            .local
            .execute(
                "INSERT INTO run_queue(execution_id,issue_id,rank,added_at,seat_place,membership_id,paced_grant)
                 VALUES('e','i',1,1,0,'m','{\"id\":\"g\",\"grantedAt\":1,\"accountId\":\"gone\"}')",
                (),
            )
            .await
            .unwrap();
        let started = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
            })
            .await
            .unwrap()
        };
        assert_eq!(started, Ok(false));
        assert_eq!(request_state(&orch, "req").await.0, "queued");
        assert_eq!(
            text(&orch, "SELECT r.status || ':' || t.state FROM runs r JOIN turns t ON t.run_id=r.id WHERE r.id='cold'").await,
            "starting:pending"
        );
        assert_eq!(
            number(
                &orch,
                "SELECT COUNT(*) FROM events WHERE event_type='system:error'"
            )
            .await,
            0
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_recovers_queued_and_leased_private_work_without_duplicate_backend_start() {
        for initial_state in ["queued", "leased"] {
            let (orch, _, snapshot) =
                lifecycle_fixture(&format!("ordinary-startup-recovery-{initial_state}.db")).await;
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted = starts.clone();
            let _backend = cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
            cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
                .await
                .unwrap();
            if initial_state == "queued" {
                orch.db.local.execute(
                    "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
                    (),
                ).await.unwrap();
            }

            super::recover_on_startup(&orch).await;
            super::recover_on_startup(&orch).await;
            promote_and_settle(&orch);

            assert_eq!(
                starts.load(std::sync::atomic::Ordering::SeqCst),
                1,
                "{initial_state} startup recovery must start the backend exactly once"
            );
            assert_eq!(orch.process_state.has_process("cold"), Some(true));
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn startup_recovery_spares_a_launch_this_boot_already_leased() {
        let (orch, _, snapshot) = lifecycle_fixture("ordinary-startup-boot-fence.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        cairn_core_base::storage::persist_prepared_ordinary_launch(
            &orch.db.local,
            snapshot.clone(),
        )
        .await
        .unwrap();
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req'",
            (),
        ).await.unwrap();
        let owner = super::private_lease_owner(&orch);
        let now = chrono::Utc::now().timestamp();
        let lease = match cairn_core_base::storage::lease_next_admission_within(
            &orch.db.local,
            "private-runtime",
            "lane",
            &owner,
            now,
            now + 300,
            cairn_core_base::storage::RuntimeResourceCapacity {
                resident_process_units: u32::MAX,
                logical_stream_units: u32::MAX,
            },
            None,
            None,
            cairn_core_base::storage::MemoryPriority::Interactive,
            None,
            None,
            None,
        )
        .await
        .unwrap()
        {
            cairn_core_base::storage::LeaseDecision::Leased(lease) => lease,
            other => panic!("expected a lease, got {other:?}"),
        };

        super::recover_on_startup(&orch).await;
        assert_eq!(
            request_state(&orch, "req").await,
            ("leased".to_string(), None),
            "this boot's lease is not requeued"
        );
        assert!(
            super::start_leased(&orch, super::OrdinaryLease::Private(lease), snapshot).unwrap()
        );

        super::recover_on_startup(&orch).await;
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "active");
        assert_eq!(request.lease_owner.as_deref(), Some(owner.as_str()));
        assert_eq!(request.lease_generation, 2);
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
        let status = text(&orch, "SELECT status FROM runs WHERE id='cold'").await;
        assert_ne!(status, "crashed");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn watchdog_reclaim_cannot_start_the_same_prepared_launch_twice() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-watchdog-reclaim.db").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap();
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET lease_expires_at = 1 WHERE request_id = 'req'",
            (),
        ).await.unwrap();
        assert_eq!(
            cairn_core_base::storage::reap_expired_admissions(&orch.db.local, 2)
                .await
                .unwrap(),
            1
        );
        promote_and_settle(&orch);

        assert_eq!(
            starts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "watchdog reclamation must not cross the backend start boundary for a consumed prepared launch"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn stale_generation_terminal_callback_cannot_release_replacement_claim() {
        let (orch, _, _) = lifecycle_fixture("ordinary-stale-terminal.db").await;
        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state = 'active', lease_owner = 'replacement', lease_generation = 2, lease_expires_at = 9999999999 WHERE request_id = 'req'",
            (),
        ).await.unwrap();

        assert!(!cairn_core_base::storage::finish_admission_by_launch_key(
            &orch.db.local,
            "private-runtime",
            "ordinary:cold",
            "ordinary-session-promoter",
            1,
            "released",
            None,
            3,
        )
        .await
        .unwrap());
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                request.state.as_str(),
                request.lease_owner.as_deref(),
                request.lease_generation
            ),
            ("active", Some("replacement"), 2)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn warm_eviction_releases_the_dedicated_process_claim_exactly_once() {
        let (orch, _, _) = lifecycle_fixture("ordinary-warm-eviction.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.process_state.transition_to_warm("cold");

        assert!(
            cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold")
        );
        assert!(
            !cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold"),
            "a repeated eviction callback must find neither a process nor a claim"
        );
        assert_eq!(orch.process_state.take_admission_claim("cold"), None);
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "released");
    }

    #[tokio::test(flavor = "current_thread")]
    async fn process_death_retains_claim_until_release_retry_succeeds_and_fences_stale_callback() {
        let (orch, _, _) = lifecycle_fixture("ordinary-death-release-retry.db").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET state = 'active' WHERE request_id = 'req'",
                (),
            )
            .await
            .unwrap();
        orch.process_state.prepare_admission_claim(
            "cold".into(),
            ProcessAdmissionClaim {
                request_id: "req".into(),
                workspace_key: "private-runtime".into(),
                launch_key: "ordinary:cold".into(),
                owner: "ordinary-session-promoter".into(),
                generation: 1,
            },
        );
        orch.process_state
            .register_process(
                "cold".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.db
            .local
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute(
                        "CREATE TRIGGER fail_process_release BEFORE UPDATE OF state ON runtime_admission_requests
                         WHEN NEW.state = 'released' BEGIN SELECT RAISE(ABORT, 'injected release failure'); END;",
                        (),
                    )
                    .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();

        cairn_core::internal::orchestrator::lifecycle::finalize_run(
            &orch,
            "cold",
            cairn_core::models::RunStatus::Crashed,
        );
        assert!(
            !cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold")
        );
        assert!(
            orch.process_state.admission_claim("cold").is_some(),
            "a transient release failure must retain the dead handle's retry carrier"
        );

        orch.db
            .local
            .exclusive(|conn| {
                Box::pin(async move {
                    conn.execute("DROP TRIGGER fail_process_release", ())
                        .await?;
                    Ok(())
                })
            })
            .await
            .unwrap();
        assert!(
            cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold")
        );
        assert!(orch.process_state.admission_claim("cold").is_none());
        let released = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(released.state, "released");

        orch.db.local.execute(
            "UPDATE runtime_admission_requests SET state='active', lease_owner='replacement', lease_generation=2 WHERE request_id='req'",
            (),
        ).await.unwrap();
        assert!(
            !cairn_core::internal::orchestrator::lifecycle::release_and_stop_process(&orch, "cold")
        );
        let replacement = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                replacement.state.as_str(),
                replacement.lease_owner.as_deref(),
                replacement.lease_generation
            ),
            ("active", Some("replacement"), 2)
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoted_cold_releases_its_lease_and_delivers_to_the_warm_process_without_starting_backend(
    ) {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-warm-race.db").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1)", ()).await.unwrap();
        let bytes = Arc::new(Mutex::new(Vec::new()));
        let stdin = Arc::new(Mutex::new(Some(
            cairn_models::session::claude::ClaudeControl::boxed(Box::new(CapturingWriter(
                bytes.clone(),
            ))),
        )));
        let handle = cairn_core::internal::agent_process::process::RunHandle::new(
            Arc::new(Mutex::new(None)),
            stdin,
            Some("s".into()),
            Some("j".into()),
        );
        orch.process_state
            .register_process("warm".into(), handle)
            .unwrap();
        orch.process_state.transition_to_warm("warm");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap();

        let state = orch
            .db
            .local
            .query_opt(
                "SELECT state FROM runtime_admission_requests WHERE request_id='req'",
                (),
                |row| row.text(0),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            state, "cancelled",
            "the unused cold lease must be generation-fenced and released"
        );
        assert_eq!(
            text(
                &orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            "exited:warm_race_reused"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_withdrawn_retry_launch_settles_the_turn_it_reserved() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-withdrawn-retry.db").await;
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='running', start_reason='retry', started_at=1 WHERE id='t'",
                (),
            )
            .await
            .unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_eq!(
            request_state(&orch, "req").await,
            (
                "cancelled".to_string(),
                Some("same-session process is not warm and idle".to_string())
            )
        );
        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            format!(
                "cancelled:{}",
                cairn_core::models::TurnEndReason::LaunchRefused
            )
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn promoted_cold_never_writes_to_a_non_idle_same_session_process() {
        for (name, occupancy) in [("starting", 0_u8), ("awaiting-host", 2_u8)] {
            let (orch, request, snapshot) =
                lifecycle_fixture(&format!("ordinary-non-warm-race-{name}.db")).await;
            let bytes = Arc::new(Mutex::new(Vec::new()));
            let handle = cairn_core::internal::agent_process::process::RunHandle::new(
                Arc::new(Mutex::new(None)),
                Arc::new(Mutex::new(Some(
                    cairn_models::session::claude::ClaudeControl::boxed(Box::new(CapturingWriter(
                        bytes.clone(),
                    ))),
                ))),
                Some("s".into()),
                Some("j".into()),
            );
            orch.process_state
                .register_process("existing".into(), handle)
                .unwrap();
            if occupancy > 0 {
                orch.process_state.begin_turn("existing", "existing-turn");
            }
            if occupancy == 2 {
                orch.process_state
                    .yield_for_host("existing", "existing-turn");
            }
            let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
                CountingBackend(starts.clone()),
            ));

            assert!(
                !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot)
                    .unwrap()
            );
            assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
            assert!(
                bytes.lock().unwrap().is_empty(),
                "{name} process received concurrent stdin"
            );
            assert_eq!(
                cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
                    .await
                    .unwrap()
                    .unwrap()
                    .state,
                "cancelled"
            );
        }
    }

    async fn assert_withdrawn_without_a_crash(orch: &Orchestrator, detail: &str, rival: &str) {
        assert_eq!(
            request_state(orch, "req").await,
            ("cancelled".to_string(), Some(detail.to_string()))
        );
        assert_eq!(
            text(
                orch,
                "SELECT status || ':' || COALESCE(exit_reason, '') FROM runs WHERE id='cold'"
            )
            .await,
            format!("exited:{}", super::LAUNCH_SUPERSEDED_EXIT_REASON),
            "the run is settled the moment the lease closes, not left to the reaper"
        );
        assert_eq!(
            text(
                orch,
                "SELECT state || ':' || COALESCE(end_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            "cancelled:launch_refused",
            "a superseded launch's turn is not failed work"
        );
        assert_eq!(
            text(
                orch,
                "SELECT COALESCE(failure_reason, '') FROM turns WHERE id='t'"
            )
            .await,
            detail,
            "the refusal is read off the turn"
        );
        assert!(delivery_returned(orch, "j", "t").await);
        assert_eq!(cairn_core::runs::reap::reap_stale_runs(orch), 0);
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        let snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}},
                    {"id": "pr", "nodeType": "pr", "name": "PR", "position": {"x": 1.0, "y": 0.0}}
                ],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string();
        orch.db
            .local
            .execute("UPDATE executions SET snapshot=?1 WHERE id='e'", [snapshot])
            .await
            .unwrap();
        let derived = || async {
            orch.db
                .local
                .read(|conn| {
                    Box::pin(async move {
                        cairn_core::execution::advancement::recompute_job_status_conn(conn, "j")
                            .await
                    })
                })
                .await
                .unwrap()
        };
        assert_eq!(
            derived().await,
            cairn_core::models::JobStatus::Running,
            "the superseding run is the job's live work"
        );
        orch.db
            .local
            .execute(
                "UPDATE runs SET status='crashed', exit_reason='crash', exited_at=2, updated_at=2 WHERE id=?1",
                [rival],
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE turns SET state='interrupted', end_reason='crash', ended_at=2, updated_at=2
                   WHERE run_id=?1 AND state='running'",
                [rival],
            )
            .await
            .unwrap();
        assert_eq!(
            derived().await,
            cairn_core::models::JobStatus::Pending,
            "with the rival gone and any served turn cut, the job rests resumable"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn session_fence_withdraws_closed_and_noncurrent_cold_and_warm_launches() {
        for warm in [false, true] {
            for closed in [false, true] {
                let (orch, request, snapshot) =
                    lifecycle_fixture(&format!("ordinary-session-fence-{warm}-{closed}.db")).await;
                brief(&orch, "cold", "t", "j").await;
                let bytes = Arc::new(Mutex::new(Vec::new()));
                if warm {
                    orch.db.local.execute(
                        "INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('warm','p','i','j','s','live',1,1)", (),
                    ).await.unwrap();
                    let handle = cairn_core::internal::agent_process::process::RunHandle::new(
                        Arc::new(Mutex::new(None)),
                        Arc::new(Mutex::new(Some(
                            cairn_models::session::claude::ClaudeControl::boxed(Box::new(
                                CapturingWriter(bytes.clone()),
                            )),
                        ))),
                        Some("s".into()),
                        Some("j".into()),
                    );
                    orch.process_state
                        .register_process("warm".into(), handle)
                        .unwrap();
                    orch.process_state.transition_to_warm("warm");
                }
                if closed {
                    orch.db
                        .local
                        .execute(
                            "UPDATE sessions SET status='closed',closed_at=2 WHERE id='s'",
                            (),
                        )
                        .await
                        .unwrap();
                } else {
                    orch.db.local.execute_script(
                        "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at) VALUES('successor','j','claude','open',2,2,2);
                         UPDATE jobs SET current_session_id='successor' WHERE id='j';",
                    ).await.unwrap();
                }
                let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
                let counted = starts.clone();
                let _backend =
                    cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                        &orch,
                        move || Box::new(CountingBackend(counted.clone())),
                    );
                assert!(!super::start_leased(
                    &orch,
                    super::OrdinaryLease::Private(request),
                    snapshot,
                )
                .unwrap());
                assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
                assert!(
                    bytes.lock().unwrap().is_empty(),
                    "closed or stale warm process received input"
                );
                assert!(!orch.process_state.has_process("cold").unwrap_or(false));
                assert_eq!(
                    request_state(&orch, "req").await,
                    (
                        "cancelled".into(),
                        Some("session closed before launch".into())
                    )
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT status || ':' || exit_reason FROM runs WHERE id='cold'"
                    )
                    .await,
                    "exited:launch_superseded"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT state || ':' || end_reason FROM turns WHERE id='t'"
                    )
                    .await,
                    "cancelled:launch_refused"
                );
                assert!(delivery_returned(&orch, "j", "t").await);
                if warm {
                    assert!(
                        orch.process_state.is_warm("warm"),
                        "fence must not consume the existing process"
                    );
                }
            }
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_superseded_by_a_busy_same_session_process_settles_its_run_without_a_crash() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-superseded-by-busy-process.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','live',1,1,1)", ()).await.unwrap();
        orch.db.local.execute("INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,started_at,updated_at) VALUES('existing-turn','s','existing','j',99,'running','follow_up',1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_withdrawn_without_a_crash(
            &orch,
            "same-session process is not warm and idle",
            "existing",
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_same_session_process_whose_run_ended_is_reaped_and_the_launch_starts() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-finalized-occupant.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','crashed',1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        let _ = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot);

        assert!(
            orch.process_state.get_occupancy("existing").is_none(),
            "the finalized run's process is reaped"
        );
        assert_eq!(
            starts.load(std::sync::atomic::Ordering::SeqCst),
            1,
            "and the launch goes on"
        );
        assert_ne!(
            request_state(&orch, "req").await.1.as_deref(),
            Some("same-session process is not warm and idle")
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_live_run_whose_registered_turn_ended_is_reaped_and_the_launch_starts() {
        let (orch, request, snapshot) = lifecycle_fixture("ordinary-ended-turn-occupant.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,started_at,created_at,updated_at) VALUES('existing','p','i','j','s','live',1,1,1)", ()).await.unwrap();
        orch.db.local.execute("INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,end_reason,created_at,started_at,ended_at,updated_at) VALUES('existing-turn','s','existing','j',99,'interrupted','follow_up','crash',1,1,1,1)", ()).await.unwrap();
        orch.process_state
            .register_process(
                "existing".into(),
                cairn_core::internal::agent_process::process::RunHandle::test_handle(
                    Some("s"),
                    Some("j"),
                ),
            )
            .unwrap();
        orch.process_state.begin_turn("existing", "existing-turn");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        let _ = super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot);

        assert!(orch.process_state.get_occupancy("existing").is_none());
        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 1);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_launch_superseded_by_a_competing_launch_settles_its_run_without_a_crash() {
        let (orch, request, snapshot) =
            lifecycle_fixture("ordinary-superseded-by-competing-launch.db").await;
        brief(&orch, "cold", "t", "j").await;
        orch.db.local.execute("INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at) VALUES('rival','p','i','j','s','starting',1,1)", ()).await.unwrap();
        let _rival = orch.claim_job_launch("j", "rival");
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        cairn_core::internal::orchestrator::session::install_test_session_backend(Box::new(
            CountingBackend(starts.clone()),
        ));

        assert!(
            !super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap()
        );

        assert_eq!(starts.load(std::sync::atomic::Ordering::SeqCst), 0);
        assert_withdrawn_without_a_crash(
            &orch,
            "session already has a process or competing launch",
            "rival",
        )
        .await;
    }

    #[tokio::test(flavor = "current_thread")]
    async fn restoration_failure_terminalizes_the_leased_generation_run_and_job() {
        let (orch, request, mut snapshot) =
            lifecycle_fixture("ordinary-restoration-failure.db").await;
        snapshot.agent_config = serde_json::Value::String("not an agent config".into());

        super::start_leased(&orch, super::OrdinaryLease::Private(request), snapshot).unwrap_err();
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(request.state, "failed");
        assert_eq!(request.lease_generation, 1);
        assert_eq!(request.lease_owner.as_deref(), Some(super::OWNER));

        let run = orch
            .db
            .local
            .query_opt(
                "SELECT status, exit_reason FROM runs WHERE id='cold'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (run.0.as_str(), run.1.as_deref()),
            ("crashed", Some("session_start_failed"))
        );
        let turn_state = orch
            .db
            .local
            .query_opt("SELECT state FROM turns WHERE id='t'", (), |row| {
                row.text(0)
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(turn_state, "failed");
    }

    struct ClaudeLikeBackend(Arc<std::sync::atomic::AtomicUsize>, std::time::Duration);

    impl AgentBackend for ClaudeLikeBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            self.0.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            std::thread::sleep(self.1);
            let run_id = config.run_id;
            cairn_core::execution::jobs::spawn_reports_first_output(orch, &run_id);
            orch.process_state
                .register_process(
                    run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn install_claude_like(
        orch: &Orchestrator,
    ) -> (Arc<std::sync::atomic::AtomicUsize>, impl Sized) {
        install_slow_claude_like(orch, std::time::Duration::ZERO)
    }

    fn install_slow_claude_like(
        orch: &Orchestrator,
        delay: std::time::Duration,
    ) -> (Arc<std::sync::atomic::AtomicUsize>, impl Sized) {
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                orch,
                move || Box::new(ClaudeLikeBackend(counted.clone(), delay)),
            );
        (starts, backend)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_promotion_passes_never_lease_past_the_boot_ramp_window() {
        let orch = ramp_fixture("boot-ramp-concurrent.db", 10).await;
        let (starts, _backend) =
            install_slow_claude_like(&orch, std::time::Duration::from_millis(50));
        let passes: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for pass in passes {
            pass.await.unwrap().unwrap();
        }
        let settle = orch.clone();
        tokio::task::spawn_blocking(move || settle.private_lanes.wait_for_passes())
            .await
            .unwrap();
        assert_eq!(started(&starts), 4);
        assert_eq!(orch.private_lanes.warming_runs().len(), 4);
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests WHERE state IN ('leased','starting','active')"
            )
            .await,
            "4"
        );
    }

    struct GatedBackend {
        starts: StartCounts,
        gated: String,
        fail: bool,
        gate: Gate,
    }

    impl AgentBackend for GatedBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id;
            *self
                .starts
                .lock()
                .unwrap()
                .entry(run_id.clone())
                .or_default() += 1;
            if run_id == self.gated {
                let (open, opened) = &*self.gate;
                let (guard, waited) = opened
                    .wait_timeout_while(
                        open.lock().unwrap(),
                        std::time::Duration::from_secs(10),
                        |open| !*open,
                    )
                    .unwrap();
                drop(guard);
                assert!(
                    !waited.timed_out(),
                    "run {run_id}'s gated start was never opened"
                );
                if self.fail {
                    return Err("injected start failure".into());
                }
            }
            orch.process_state
                .register_process(
                    run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    type StartCounts = Arc<Mutex<std::collections::HashMap<String, usize>>>;
    type Gate = Arc<(Mutex<bool>, std::sync::Condvar)>;

    fn install_gated(
        orch: &Orchestrator,
        gated: &str,
        fail: bool,
    ) -> (StartCounts, Gate, impl Sized) {
        let starts = StartCounts::default();
        let gate: Gate = Arc::new((Mutex::new(false), std::sync::Condvar::new()));
        let (counted, held, gated) = (starts.clone(), gate.clone(), gated.to_string());
        let backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                orch,
                move || {
                    Box::new(GatedBackend {
                        starts: counted.clone(),
                        gated: gated.clone(),
                        fail,
                        gate: held.clone(),
                    })
                },
            );
        (starts, gate, backend)
    }

    fn open_gate(gate: &Gate) {
        *gate.0.lock().unwrap() = true;
        gate.1.notify_all();
    }

    fn starts_of(starts: &StartCounts, run: &str) -> usize {
        starts.lock().unwrap().get(run).copied().unwrap_or(0)
    }

    async fn until_state(orch: &Orchestrator, id: &str, states: &[&str]) {
        for _ in 0..1_000 {
            if states.contains(&request_state(orch, id).await.0.as_str()) {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!(
            "{id} never reached {states:?}; it is {}",
            request_state(orch, id).await.0
        );
    }

    async fn settle(orch: &Orchestrator) {
        let settling = orch.clone();
        tokio::task::spawn_blocking(move || settling.private_lanes.wait_for_passes())
            .await
            .unwrap();
    }

    fn promote_in_background(orch: &Orchestrator) {
        let orch = orch.clone();
        std::thread::spawn(move || super::promote_private_lane_blocking(&orch, "lane").unwrap());
    }

    async fn empty_lane_fixture(
        name: &str,
        gc: Arc<cairn_core::internal::agent_process::gc::WarmProcessGC>,
    ) -> (
        Orchestrator,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
    ) {
        let (orch, _, snapshot) = lifecycle_fixture_with_gc(name, Some(gc)).await;
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        (orch, snapshot)
    }

    async fn needs_network(orch: &Orchestrator, id: &str) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json=json_set(claim_json,'$.requiresNetwork',json('true')) WHERE request_id=?1",
                (id.to_string(),),
            )
            .await
            .unwrap();
    }

    async fn go_offline(orch: &Orchestrator) -> cairn_core_base::storage::HostOfflineHold {
        use cairn_core_base::services::host_network::RouteEvidence;
        let now = chrono::Utc::now().timestamp();
        cairn_core::internal::orchestrator::host_network::apply(orch, &RouteEvidence::NoRoute, now)
            .await;
        cairn_core::internal::orchestrator::host_network::apply(
            orch,
            &RouteEvidence::NoRoute,
            now + 2,
        )
        .await;
        orch.host_network
            .offline_hold()
            .expect("the outage is confirmed")
    }

    async fn come_back(orch: &Orchestrator) {
        let now = chrono::Utc::now().timestamp();
        cairn_core::internal::orchestrator::host_network::apply(
            orch,
            &cairn_core_base::services::host_network::RouteEvidence::UsableRoute,
            now,
        )
        .await;
    }

    async fn wait_episode(orch: &Orchestrator, id: &str) -> Option<String> {
        orch.db
            .local
            .query_one(
                "SELECT network_wait_episode_id FROM runtime_admission_requests WHERE request_id=?1",
                (id.to_string(),),
                |row| row.opt_text(0),
            )
            .await
            .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_offline_host_holds_hosted_launches_and_recovery_starts_each_once() {
        let (orch, snapshot) = empty_lane_fixture("lane-host-offline.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        needs_network(&orch, "req1").await;
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        let hold = go_offline(&orch).await;

        promote_and_settle(&orch);
        promote_and_settle(&orch);
        until_state(&orch, "req2", &["active"]).await;
        assert_eq!(
            starts_of(&starts, "r2"),
            1,
            "local work behind the held launch starts"
        );
        assert_eq!(starts_of(&starts, "r1"), 0, "no backend call while offline");
        assert_eq!(request_state(&orch, "req1").await, ("queued".into(), None));
        assert_eq!(
            wait_episode(&orch, "req1").await,
            Some(hold.episode_id.clone())
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r1'").await,
            "starting"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );
        let snapshot = cairn_core::internal::orchestrator::host_network::snapshot(&orch)
            .await
            .unwrap();
        assert_eq!(snapshot.waiting_launches, 1);

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1, "recovery starts it once");
        assert_eq!(wait_episode(&orch, "req1").await, None);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_lease_that_meets_an_outage_before_its_spawn_returns_to_the_queue() {
        let (orch, snapshot) = empty_lane_fixture("lane-host-offline-race.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        needs_network(&orch, "req1").await;
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        let owner = super::private_lease_owner(&orch);
        let now = chrono::Utc::now().timestamp();
        let lease = cairn_core_base::storage::lease_next_admission(
            &orch.db.local,
            "private-runtime",
            "lane",
            &owner,
            now,
            now + 300,
        )
        .await
        .unwrap()
        .expect("leased while online");
        let launch = cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        let hold = go_offline(&orch).await;

        let starter = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            super::start_leased(&starter, super::OrdinaryLease::Private(lease), launch)
        })
        .await
        .unwrap();
        assert_eq!(started, Ok(false));
        let request = cairn_core_base::storage::get_admission_request(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (
                request.state.as_str(),
                request.lease_generation,
                request.failure_detail
            ),
            ("queued", 1, None)
        );
        assert_eq!(wait_episode(&orch, "req1").await, Some(hold.episode_id));
        promote_and_settle(&orch);
        assert_eq!(
            request_state(&orch, "req1").await.0,
            "queued",
            "no requeue spin"
        );
        assert_eq!(starts_of(&starts, "r1"), 0);
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_held_launch_that_adds_no_process_survives_restart_and_starts_once() {
        let (orch, snapshot) =
            empty_lane_fixture("lane-host-offline-stateless.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET claim_json='{\"residentProcessUnits\":0,\"logicalStreamUnits\":1,\"requiresNetwork\":true}' WHERE request_id='req1'",
                (),
            )
            .await
            .unwrap();
        let (starts, _gate, _backend) = install_gated(&orch, "none", false);
        go_offline(&orch).await;
        promote_and_settle(&orch);
        assert_eq!(request_state(&orch, "req1").await.0, "queued");
        super::recover_on_startup(&orch).await;
        settle(&orch).await;
        assert_eq!(request_state(&orch, "req1").await.0, "queued");
        assert_eq!(starts_of(&starts, "r1"), 0);
        let published = cairn_core::internal::orchestrator::host_network::snapshot(&orch)
            .await
            .unwrap();
        assert_eq!(published.waiting_launches, 1);

        come_back(&orch).await;
        until_state(&orch, "req1", &["active"]).await;
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(
            text(&orch, "SELECT data FROM events WHERE id='ev1'").await,
            "{\"eventType\":\"user\",\"content\":\"queued 1\",\"isError\":false}",
            "the original input is what it was"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_slow_start_does_not_delay_the_next_admission_and_never_starts_twice() {
        use cairn_core::execution::jobs::parked_writes::until;
        let limit = std::time::Duration::from_secs(10);
        let (orch, snapshot) = empty_lane_fixture("lane-slow-start.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&orch, "lane"))
        };
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;
        tokio::time::timeout(limit, first)
            .await
            .expect("the pass that leased r1 does not wait for its start")
            .unwrap()
            .unwrap();

        queue_launch(&orch, &snapshot, 2, "starting").await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for trigger in triggers {
            tokio::time::timeout(limit, trigger)
                .await
                .expect("a trigger returns while r1 is still starting")
                .unwrap()
                .unwrap();
        }
        until_state(&orch, "req2", &["active"]).await;
        assert_eq!(orch.process_state.has_process("r2"), Some(true));
        let req1 = cairn_core_base::storage::get_admission_request(&orch.db.local, "req1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (req1.state.as_str(), req1.lease_generation),
            ("starting", 1),
            "r1 is still mid-start under its original lease"
        );

        open_gate(&gate);
        settle(&orch).await;
        assert_eq!(request_state(&orch, "req1").await.0, "active");
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(starts_of(&starts, "r2"), 1);
        assert!(
            orch.private_lanes
                .enter_pass(super::WORKSPACE, "lane")
                .is_some(),
            "every pass ended and freed the lane"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn overlapping_starts_for_one_session_reach_the_backend_once() {
        use cairn_core::execution::jobs::parked_writes::until;
        let (orch, snapshot) = empty_lane_fixture("lane-same-session.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);
        promote_in_background(&orch);
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;

        queue_launch(&orch, &snapshot, 2, "starting").await;
        orch.db
            .local
            .execute_script(
                "UPDATE runs SET job_id='j1', session_id='s1', run_seq=NULL WHERE id='r2';
                 UPDATE turns SET job_id='j1', session_id='s1', sequence=2 WHERE id='t2';
                 UPDATE prepared_ordinary_launches SET job_id='j1', session_id='s1',
                   session_start_json=replace(session_start_json,'s2','s1') WHERE request_id='req2';",
            )
            .await
            .unwrap();
        promote_in_background(&orch);
        until_state(&orch, "req2", &["leased"]).await;
        assert_eq!(starts_of(&starts, "r2"), 0, "r2 waits behind r1's start");

        open_gate(&gate);
        settle(&orch).await;
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(
            starts_of(&starts, "r2"),
            0,
            "the session's second launch never started"
        );
        assert_ne!(orch.process_state.has_process("r2"), Some(true));
        let req2 = request_state(&orch, "req2").await.0;
        assert!(
            !matches!(req2.as_str(), "leased" | "starting" | "active"),
            "r2's lease was closed, not left holding a unit: {req2}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_in_flight_is_charged_so_memory_stops_the_pass_after_it() {
        let gc = Arc::new(
            cairn_core::internal::agent_process::gc::WarmProcessGC::with_probe(
                6,
                Arc::new(
                    cairn_core::internal::agent_process::memory::StubMemoryProbe::new(Some(
                        cairn_core::internal::agent_process::memory::SystemMemory {
                            total: 16 << 30,
                            available: 7 << 29,
                        },
                    )),
                ),
            ),
        );
        let (orch, _, snapshot) =
            lifecycle_fixture_with_gc("lane-memory-charge.db", Some(gc)).await;
        hold_cold_active(&orch).await;
        for n in 2..=4 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, gate, _backend) = install_gated(&orch, "r2", false);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(
            request_state(&orch, "req2").await.0.as_str(),
            "leased" | "starting"
        ));
        for id in ["req3", "req4"] {
            assert_eq!(request_state(&orch, id).await.0, "queued");
        }
        let budget = cairn_core::execution::jobs::private_lane_budgets(&orch)
            .await
            .unwrap()
            .into_iter()
            .find(|budget| budget.lane == "lane")
            .unwrap();
        assert!(
            matches!(
                budget.shortfall,
                Some(cairn_core_base::storage::LaneShortfall::Memory {
                    in_flight_bytes,
                    ..
                }) if in_flight_bytes == 1 << 30
            ),
            "the head waits on the 1 GiB charged to r2's start: {:?}",
            budget.shortfall
        );

        open_gate(&gate);
        settle(&orch).await;
        for run in ["r2", "r3", "r4"] {
            assert!(starts_of(&starts, run) <= 1, "{run} started at most once");
        }
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_blocked_head_asks_for_room_outside_the_ramp_section() {
        let (mut orch, _, snapshot) =
            lifecycle_fixture_with_gc("ramp-room-request.db", Some(roomy_gc())).await;
        orch.boot_at = chrono::Utc::now().timestamp();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        park_cold_warm(&orch).await;
        queue_launch(&orch, &snapshot, 2, "starting").await;

        promote_and_settle(&orch);

        let requests = orch.private_lanes.room_requests();
        assert_eq!(
            requests.first(),
            Some(&true),
            "the blocked head asked for room with the ramp section free: {requests:?}"
        );
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_unmeasured_host_starts_one_launch_at_a_time() {
        use cairn_core::execution::jobs::parked_writes::until;
        let unmeasured = Arc::new(
            cairn_core::internal::agent_process::gc::WarmProcessGC::with_probe(
                6,
                Arc::new(cairn_core::internal::agent_process::memory::StubMemoryProbe::new(None)),
            ),
        );
        let (orch, snapshot) = empty_lane_fixture("lane-unmeasured.db", unmeasured).await;
        for n in 1..=3 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, gate, _backend) = install_gated(&orch, "r1", false);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        until("r1's start reaches the backend", || {
            starts_of(&starts, "r1") == 1
        })
        .await;
        for _ in 0..3 {
            let trigger = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::promote_private_lane_blocking(&trigger, "lane")
            })
            .await
            .unwrap()
            .unwrap();
        }
        assert_eq!(request_state(&orch, "req1").await.0, "starting");
        for id in ["req2", "req3"] {
            assert_eq!(request_state(&orch, id).await.0, "queued");
        }
        let budget = cairn_core::execution::jobs::private_lane_budgets(&orch)
            .await
            .unwrap()
            .into_iter()
            .find(|budget| budget.lane == "lane")
            .unwrap();
        assert_eq!(
            budget.shortfall,
            Some(cairn_core_base::storage::LaneShortfall::MemoryUnmeasured {
                in_flight_requests: 1
            })
        );

        open_gate(&gate);
        for id in ["req1", "req2", "req3"] {
            until_state(&orch, id, &["active"]).await;
        }
        settle(&orch).await;
        for run in ["r1", "r2", "r3"] {
            assert_eq!(starts_of(&starts, run), 1, "{run} started once");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_pipe_floor_handback_is_not_leased_again_until_the_floor_clears() {
        use cairn_core::execution::jobs::parked_writes::{
            hold_the_only_write_slot, until, waiting_from,
        };
        let (mut orch, snapshot) = empty_lane_fixture("lane-floor-handback.db", roomy_gc()).await;
        cairn_core::execution::jobs::parked_writes::journal_startup_writes_landed(&orch);
        orch.measure_pipe_floor_for_test();
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        let lease = |orch: &Orchestrator| {
            let db = orch.db.local.clone();
            async move {
                let request = cairn_core_base::storage::get_admission_request(&db, "req1")
                    .await
                    .unwrap()
                    .unwrap();
                (request.state, request.lease_generation)
            }
        };
        let promote = |orch: &Orchestrator| {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || {
                super::promote_private_lane_blocking(&orch, "lane").unwrap();
                orch.private_lanes.wait_for_passes();
            })
        };

        let db = orch.db.local.clone();
        let (release, holder) = hold_the_only_write_slot(&db).await;
        let pass = promote(&orch);
        until("the claim parks on a healthy floor reading", || {
            waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        orch.engage_pipe_floor_for_test();
        release.add_permits(1);
        holder.await.unwrap();
        pass.await.unwrap();
        assert_eq!(
            lease(&orch).await,
            ("queued".to_string(), 1),
            "leased once on the overtaken reading, handed back once"
        );

        let writes = db.write_transaction_count();
        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
        assert_eq!(
            db.write_transaction_count(),
            writes,
            "nothing claims while the floor holds and no trigger arrives"
        );
        promote(&orch).await.unwrap();
        assert_eq!(
            lease(&orch).await,
            ("queued".to_string(), 1),
            "a trigger under the floor is refused at the claim"
        );
        assert_eq!(started(&starts), 0);

        orch.clear_pipe_floor_for_test();
        promote(&orch).await.unwrap();
        assert_eq!(lease(&orch).await, ("active".to_string(), 2));
        assert_eq!(started(&starts), 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_that_fails_off_the_pass_promotes_the_launch_behind_it() {
        let (orch, snapshot) = empty_lane_fixture("lane-failed-start.db", roomy_gc()).await;
        set_ceiling(&orch, 1);
        queue_launch(&orch, &snapshot, 1, "starting").await;
        queue_launch(&orch, &snapshot, 2, "starting").await;
        let (starts, gate, _backend) = install_gated(&orch, "r1", true);

        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            request_state(&orch, "req2").await.0,
            "queued",
            "the pass ended with r1 holding the lane's one unit"
        );

        open_gate(&gate);
        wait_until_started(&orch, "r2").await;
        assert_eq!(request_state(&orch, "req1").await.0, "failed");
        assert_eq!(starts_of(&starts, "r1"), 1);
        assert_eq!(starts_of(&starts, "r2"), 1);
        settle(&orch).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_parked_claim_folds_every_trigger_and_its_rerun_leases_what_they_enqueued() {
        use cairn_core::execution::jobs::parked_writes::{
            hold_the_only_write_slot, spawn_write, spawned_writes_waiting, until, waiting_from,
        };
        let (orch, _, snapshot) = lifecycle_fixture("lane-parked-claim.db").await;
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET resource_lane='elsewhere' WHERE request_id='req2'",
                (),
            )
            .await
            .unwrap();
        let (starts, _backend) = install_claude_like(&orch);
        let db = orch.db.local.clone();
        let (release, holder) = hold_the_only_write_slot(&db).await;

        let first = {
            let orch = orch.clone();
            tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&orch, "lane"))
        };
        until("the pass's claim parks", || {
            waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        let enqueue = spawn_write(
            &db,
            "UPDATE runtime_admission_requests SET resource_lane='lane' WHERE request_id='req2'",
        );
        until("the enqueue waits behind the claim", || {
            spawned_writes_waiting(&db) == 1 && waiting_from(&db, "runtime_admission/claim.rs") == 1
        })
        .await;
        let triggers: Vec<_> = (0..10)
            .map(|_| {
                let orch = orch.clone();
                tokio::task::spawn_blocking(move || {
                    super::promote_private_lane_blocking(&orch, "lane")
                })
            })
            .collect();
        for trigger in triggers {
            trigger.await.unwrap().unwrap();
        }
        assert_eq!(
            waiting_from(&db, "runtime_admission/claim.rs"),
            1,
            "ten triggers against a parked claim add no claim beside it"
        );
        assert_eq!(spawned_writes_waiting(&db), 1, "the enqueue still waits");

        release.add_permits(1);
        holder.await.unwrap();
        enqueue.await.unwrap();
        first.await.unwrap().unwrap();
        settle(&orch).await;
        assert_eq!(started(&starts), 1, "the rerun started the enqueued launch");
        assert_eq!(request_state(&orch, "req2").await.0, "active");
        assert_eq!(waiting_from(&db, "runtime_admission/claim.rs"), 0);
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_expired_lease_of_a_live_session_still_holds_its_unit() {
        let (orch, _, snapshot) = lifecycle_fixture("expired-live-lease.db").await;
        let (starts, _backend) = install_claude_like(&orch);
        set_ceiling(&orch, 1);
        hold_cold_active(&orch).await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET lease_expires_at=1 WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        queue_launch(&orch, &snapshot, 2, "starting").await;

        promote_and_settle(&orch);
        cairn_core::execution::jobs::promote_private_lanes_for_test(&orch);
        cairn_core::runs::reap::reap_stale_runs(&orch);

        assert_eq!(started(&starts), 0, "no admission past the ceiling");
        assert_eq!(request_state(&orch, "req").await.0, "active");
        assert_eq!(request_state(&orch, "req2").await.0, "queued");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn startup_recovery_holds_every_queued_launch_until_readiness_then_starts_each_once() {
        let (mut orch, _, snapshot) = lifecycle_fixture("startup-readiness-hold.db").await;
        orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=2 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, _backend) = install_claude_like(&orch);

        super::recover_on_startup(&orch).await;
        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(started(&starts), 0, "nothing starts before readiness");
        for n in 1..=2 {
            assert_eq!(request_state(&orch, &format!("req{n}")).await.0, "queued");
            assert_eq!(
                text(&orch, &format!("SELECT state FROM turns WHERE id='t{n}'")).await,
                "pending"
            );
        }
        let reaper = orch.clone();
        tokio::task::spawn_blocking(move || cairn_core::runs::reap::reap_stale_runs(&reaper))
            .await
            .unwrap();
        for n in 1..=2 {
            assert_eq!(
                text(&orch, &format!("SELECT status FROM runs WHERE id='r{n}'")).await,
                "starting",
                "a held launch is a launch in flight, not a run to settle"
            );
        }
        orch.mark_startup_recovery_ready();
        for _ in 0..500 {
            if started(&starts) == 2 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        assert_eq!(started(&starts), 2, "readiness drains the held queue");
        let pass = orch.clone();
        tokio::task::spawn_blocking(move || super::promote_private_lane_blocking(&pass, "lane"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(started(&starts), 2, "each held launch starts once");
    }

    async fn held_launch_fixture(
        name: &str,
        session_backend: &str,
    ) -> (
        Orchestrator,
        Arc<std::sync::atomic::AtomicUsize>,
        impl Sized,
    ) {
        let (mut orch, _, _) = lifecycle_fixture(name).await;
        orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
        orch.db
            .local
            .execute_script(format!(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE sessions SET backend='{session_backend}' WHERE id='s';"
            ))
            .await
            .unwrap();
        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        brief(&orch, "cold", "t", "j").await;
        (orch, starts, backend)
    }

    fn stateless_prepared(orch: &Orchestrator) -> super::PreparedJob {
        super::PreparedJob {
            launch_branch: None,
            resume_json: None,
            initial_input_is_operator: false,
            credential_access: cairn_core::credentials::CredentialAccess::PromptAllowed,
            login_account: None,
            job_id: "j".into(),
            project_id: "p".into(),
            run_id: "cold".into(),
            session_id: "s".into(),
            session_start: cairn_core::internal::backends::SessionStart::New {
                session_id: "s".into(),
            },
            prompt: "queued hello".into(),
            job_model: Some(cairn_core::models::Model::from("openrouter/auto")),
            agent_config: None,
            artifact_schema_info: None,
            execution_id: Some("e".into()),
            turn_id: "t".into(),
            start_reason: cairn_core::models::TurnStartReason::FollowUp,
            origin: cairn_core_base::storage::LaunchOrigin::Background,
            launch_claim: Some(orch.claim_job_launch("j", "cold")),
        }
    }

    async fn defer_stateless_launch(orch: &Orchestrator, starts: &std::sync::atomic::AtomicUsize) {
        let mut prepared = stateless_prepared(orch);
        assert!(
            !super::enqueue_or_start(orch, &mut prepared, None).unwrap(),
            "a deferred launch reports that no process holds its prompt yet"
        );
        drop(prepared);
        assert_held_before_readiness(orch, starts).await;
    }

    async fn assert_held_before_readiness(
        orch: &Orchestrator,
        starts: &std::sync::atomic::AtomicUsize,
    ) {
        assert_eq!(
            orch.claimed_launch_run("j").as_deref(),
            Some("cold"),
            "the deferral keeps the launch claim"
        );
        let reaper = orch.clone();
        tokio::task::spawn_blocking(move || cairn_core::runs::reap::reap_stale_runs(&reaper))
            .await
            .unwrap();
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "starting",
            "the reaper spares a claimed launch"
        );
        assert_eq!(started(starts), 0, "nothing starts before readiness");
    }

    async fn open_readiness_and_await_release(orch: &Orchestrator) {
        orch.mark_startup_recovery_ready();
        for _ in 0..3000 {
            if orch.claimed_launch_run("j").is_none() {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("the deferral never released its claim after readiness");
    }

    async fn invalidate_stateless_session(orch: &Orchestrator, noncurrent: bool) {
        let sql = if noncurrent {
            "INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('successor','j','openrouter','open',2,2,2);
             UPDATE jobs SET current_session_id='successor' WHERE id='j';"
        } else {
            "UPDATE sessions SET status='closed', terminal_reason='rotated_cache_expiry',
               closed_at=2 WHERE id='s';"
        };
        orch.db.local.execute_script(sql).await.unwrap();
    }

    async fn assert_stateless_withdrawn(
        orch: &Orchestrator,
        starts: &std::sync::atomic::AtomicUsize,
    ) {
        assert_eq!(started(starts), 0, "no provider received the prompt");
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
        assert_eq!(
            text(orch, "SELECT status FROM runs WHERE id='cold'").await,
            "exited"
        );
        assert_eq!(
            text(orch, "SELECT exit_reason FROM runs WHERE id='cold'").await,
            super::LAUNCH_SUPERSEDED_EXIT_REASON
        );
        assert_eq!(
            text(orch, "SELECT state FROM turns WHERE id='t'").await,
            "cancelled"
        );
        assert_eq!(
            text(orch, "SELECT end_reason FROM turns WHERE id='t'").await,
            cairn_core::models::TurnEndReason::LaunchRefused.to_string()
        );
        assert!(delivery_returned(orch, "j", "t").await);
        assert_eq!(
            text(
                orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
            )
            .await,
            "0",
            "stateless withdrawal never creates an admission row"
        );
        assert!(orch.claimed_launch_run("j").is_none());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn direct_stateless_session_fence_withdraws_closed_and_noncurrent_launches() {
        for noncurrent in [false, true] {
            for claimed in [false, true] {
                let (orch, starts, _backend) = held_launch_fixture(
                    &format!("direct-stateless-fence-{noncurrent}-{claimed}.db"),
                    "openrouter",
                )
                .await;
                orch.db
                    .local
                    .execute("UPDATE turns SET run_id=NULL WHERE id='t'", ())
                    .await
                    .unwrap();
                invalidate_stateless_session(&orch, noncurrent).await;
                orch.mark_startup_recovery_ready();
                let mut prepared = stateless_prepared(&orch);
                if !claimed {
                    drop(prepared.launch_claim.take());
                }
                assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
                assert!(
                    prepared.launch_claim.is_none(),
                    "withdrawal relinquishes its own claim before recomputing, even while preparation lives"
                );
                assert_stateless_withdrawn(&orch, &starts).await;
                assert_eq!(
                    text(&orch, "SELECT run_id FROM turns WHERE id='t'").await,
                    "cold"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stateless_launch_forgets_only_a_removed_login_account() {
        cairn_core::security::secret_store::open_for_test();
        for removed in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("stateless-login-account-{removed}.db"),
                "openrouter",
            )
            .await;
            std::fs::create_dir_all(&orch.config_dir).unwrap();
            let key = |label: &str| {
                orch.add_account(
                    cairn_core::credentials::ApiProvider::OpenRouter,
                    label.into(),
                    cairn_core::credentials::ProviderAuth::ApiKey {
                        value: format!("{label}-key"),
                    },
                    None,
                )
                .unwrap()
                .id
            };
            let waited_for = key("Waited");
            key("Other");
            if removed {
                orch.remove_account(&waited_for).unwrap();
            }
            orch.mark_startup_recovery_ready();
            let mut prepared = stateless_prepared(&orch);
            prepared.login_account = Some(waited_for.clone());
            let started_now = super::enqueue_or_start(&orch, &mut prepared, None);
            assert_eq!(started(&starts), 1, "{started_now:?}");
            assert_eq!(prepared.login_account, (!removed).then_some(waited_for));
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_stateless_session_fence_rechecks_closed_and_noncurrent_after_readiness() {
        for noncurrent in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("deferred-stateless-fence-{noncurrent}.db"),
                "openrouter",
            )
            .await;
            defer_stateless_launch(&orch, &starts).await;
            invalidate_stateless_session(&orch, noncurrent).await;

            open_readiness_and_await_release(&orch).await;
            assert_stateless_withdrawn(&orch, &starts).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stateless_session_fence_fails_closed_when_durable_session_facts_are_missing() {
        for deferred in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("stateless-missing-session-facts-{deferred}.db"),
                "openrouter",
            )
            .await;
            if deferred {
                defer_stateless_launch(&orch, &starts).await;
            }
            orch.db
                .local
                .execute("UPDATE runs SET session_id=NULL WHERE id='cold'", ())
                .await
                .unwrap();

            if deferred {
                open_readiness_and_await_release(&orch).await;
            } else {
                orch.mark_startup_recovery_ready();
                let mut prepared = stateless_prepared(&orch);
                assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
            }
            assert_stateless_withdrawn(&orch, &starts).await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn stateless_session_fence_refuses_a_settled_run_or_turn() {
        for deferred in [false, true] {
            for settled_run in [false, true] {
                let (orch, starts, _backend) = held_launch_fixture(
                    &format!("stateless-settled-fence-{deferred}-{settled_run}.db"),
                    "openrouter",
                )
                .await;
                if deferred {
                    defer_stateless_launch(&orch, &starts).await;
                }
                let sql = if settled_run {
                    "UPDATE runs SET status='exited' WHERE id='cold'"
                } else {
                    "UPDATE turns SET state='cancelled',end_reason='launch_refused' WHERE id='t'"
                };
                orch.db.local.execute(sql, ()).await.unwrap();

                if deferred {
                    open_readiness_and_await_release(&orch).await;
                } else {
                    orch.mark_startup_recovery_ready();
                    let mut prepared = stateless_prepared(&orch);
                    assert!(!super::enqueue_or_start(&orch, &mut prepared, None).unwrap());
                    assert!(prepared.launch_claim.is_none());
                }
                assert_eq!(started(&starts), 0);
                assert_eq!(orch.process_state.has_process("cold"), Some(false));
                assert!(delivery_returned(&orch, "j", "t").await);
                assert_eq!(
                    text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
                    "exited"
                );
                assert_eq!(
                    text(
                        &orch,
                        "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
                    )
                    .await,
                    "0"
                );
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_stateless_launch_before_readiness_waits_holding_its_claim_then_starts_once() {
        for settle_while_held in [false, true] {
            let (orch, starts, _backend) = held_launch_fixture(
                &format!("stateless-deferral-{settle_while_held}.db"),
                "openrouter",
            )
            .await;
            defer_stateless_launch(&orch, &starts).await;
            if settle_while_held {
                orch.db
                    .local
                    .execute("UPDATE runs SET status='crashed' WHERE id='cold'", ())
                    .await
                    .unwrap();
            }

            open_readiness_and_await_release(&orch).await;
            if settle_while_held {
                assert_eq!(started(&starts), 0, "a settled run is not started");
                assert!(delivery_returned(&orch, "j", "t").await);
            } else {
                assert_eq!(started(&starts), 1, "readiness starts the launch once");
                assert_eq!(orch.process_state.has_process("cold"), Some(true));
                assert!(!delivery_returned(&orch, "j", "t").await);
            }
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_stateless_launch_deferred_before_an_outage_is_confirmed_waits_durably() {
        let (orch, starts, _backend) =
            held_launch_fixture("stateless-deferral-offline.db", "openrouter").await;
        defer_stateless_launch(&orch, &starts).await;
        go_offline(&orch).await;
        open_readiness_and_await_release(&orch).await;
        assert_eq!(started(&starts), 0, "no provider call while offline");
        let request = format!("ordinary-admission:{}", "cold");
        until_state(&orch, &request, &["queued"]).await;
        assert!(
            wait_episode(&orch, &request).await.is_some(),
            "its wait is recorded"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='cold'").await,
            "starting"
        );

        come_back(&orch).await;
        for _ in 0..1_000 {
            if started(&starts) == 1 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        settle(&orch).await;
        assert_eq!(started(&starts), 1, "recovery starts it once");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_keyless_call_before_readiness_waits_holding_its_claim_then_starts_once() {
        for (model, backend) in [("openrouter/auto", "openrouter"), ("gpt-5", "codex")] {
            let (orch, starts, _backend) =
                held_launch_fixture(&format!("call-deferral-{backend}.db"), backend).await;
            let call = cairn_core::execution::jobs::PreparedCallRun {
                job_id: "j".into(),
                run_id: "cold".into(),
                session_id: "s".into(),
                agent_config: cairn_core::models::AgentConfig {
                    id: "Explore".into(),
                    classification: cairn_domain::AgentClassification::Core,
                    read_only: false,
                    name: "Explore".into(),
                    description: String::new(),
                    prompt: String::new(),
                    models: Vec::new(),
                    workspace_id: None,
                    project_id: None,
                    created_at: 0,
                    updated_at: 0,
                    skills: None,
                    fence: None,
                    network: None,
                    allowed_mcp_servers: None,
                    icon: None,
                    selection: None,
                    extras: None,
                },
                selected_model: Some(cairn_core::models::Model::from(model)),
                prompt: "do the thing".into(),
                output_schema: cairn_core::models::OutputSchemaInfo {
                    schema: cairn_core::models::OutputSchema::Preset("return".into()),
                    artifact_name: Some("return".into()),
                    confirm_policy: cairn_core::models::ConfirmPolicy::default(),
                    tool_name: None,
                    description: None,
                },
                execution_id: None,
            };

            cairn_core::execution::jobs::calls::start_call_run(&orch, &call).unwrap();
            assert_held_before_readiness(&orch, &starts).await;
            assert_eq!(
                text(
                    &orch,
                    "SELECT CAST(COUNT(*) AS TEXT) FROM runtime_admission_requests"
                )
                .await,
                "0",
                "a {backend} call waits without a durable row"
            );

            open_readiness_and_await_release(&orch).await;
            assert_eq!(started(&starts), 1, "readiness starts the {backend} call");
            assert_eq!(orch.process_state.has_process("cold"), Some(true));
            let pass = orch.clone();
            tokio::task::spawn_blocking(move || {
                cairn_core::execution::jobs::calls::promote_call_lanes(&pass)
            })
            .await
            .unwrap();
            assert_eq!(started(&starts), 1, "the {backend} call starts once");
        }
    }

    async fn ramp_fixture(name: &str, launches: u32) -> Orchestrator {
        let (mut orch, _, snapshot) = lifecycle_fixture(name).await;
        orch.boot_at = chrono::Utc::now().timestamp();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=launches {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        orch
    }

    fn started(starts: &std::sync::atomic::AtomicUsize) -> usize {
        starts.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test(flavor = "current_thread")]
    async fn the_boot_ramp_keeps_four_spawns_warming_and_first_output_admits_the_next() {
        let orch = ramp_fixture("boot-ramp-window.db", 6).await;
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);
        for n in 5..=6 {
            assert_eq!(request_state(&orch, &format!("req{n}")).await.0, "queued");
        }
        cairn_core::runs::reap::reap_stale_runs(&orch);
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r5'").await,
            "starting"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM runs WHERE id='r6'").await,
            "starting"
        );

        cairn_core::execution::jobs::spawn_produced_first_output(&orch, "r1");
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
        promote_until_started(&orch, "r5").await;
        assert_eq!(started(&starts), 5);
        assert_eq!(request_state(&orch, "req6").await.0, "queued");
        assert_eq!(
            orch.private_lanes.warming_runs(),
            ["r2", "r3", "r4", "r5"]
                .map(String::from)
                .into_iter()
                .collect()
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_failed_start_releases_its_boot_ramp_slot() {
        let orch = ramp_fixture("boot-ramp-start-failure.db", 6).await;
        orch.db
            .local
            .execute(
                "UPDATE prepared_ordinary_launches SET agent_config_json='\"not an agent config\"' WHERE request_id='req1'",
                (),
            )
            .await
            .unwrap();
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(request_state(&orch, "req1").await.0, "failed");
        assert_eq!(started(&starts), 4, "r2 through r5 take the window");
        assert_eq!(orch.process_state.has_process("r5"), Some(true));
        assert_eq!(request_state(&orch, "req6").await.0, "queued");
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_spawn_silent_past_the_warming_timeout_releases_its_slot() {
        let orch = ramp_fixture("boot-ramp-timeout.db", 5).await;
        let (starts, _backend) = install_claude_like(&orch);

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);
        orch.private_lanes.backdate_warming(
            "r1",
            cairn_core::execution::jobs::private_lane::BOOT_RAMP_WARMING_TIMEOUT,
        );
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 5);
        assert!(!orch.private_lanes.warming_runs().contains("r1"));
    }

    #[tokio::test(flavor = "current_thread")]
    async fn an_urgent_launch_starts_while_the_boot_ramp_is_full() {
        let (mut orch, _, snapshot) = lifecycle_fixture("boot-ramp-urgent.db").await;
        orch.boot_at = chrono::Utc::now().timestamp();
        orch.db
            .local
            .execute(
                "DELETE FROM runtime_admission_requests WHERE request_id='req'",
                (),
            )
            .await
            .unwrap();
        for n in 1..=5 {
            queue_launch(&orch, &snapshot, n, "starting").await;
        }
        let (starts, _backend) = install_claude_like(&orch);
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 4);

        queue_launch(&orch, &snapshot, 6, "starting").await;
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests SET priority=1 WHERE request_id='req6'",
                (),
            )
            .await
            .unwrap();
        promote_and_settle(&orch);
        assert_eq!(orch.process_state.has_process("r6"), Some(true));
        assert_eq!(request_state(&orch, "req5").await.0, "queued");
        assert_eq!(
            orch.private_lanes.warming_runs().len(),
            5,
            "an urgent spawn still counts as warming"
        );
    }

    #[tokio::test(flavor = "current_thread")]
    async fn past_the_boot_horizon_no_spawn_window_applies() {
        let mut orch = ramp_fixture("boot-ramp-past-horizon.db", 6).await;
        orch.boot_at = 0;
        let (starts, _backend) = install_claude_like(&orch);
        promote_and_settle(&orch);
        assert_eq!(started(&starts), 6);
        assert!(orch.private_lanes.warming_runs().is_empty());
    }

    #[tokio::test(flavor = "current_thread")]
    async fn a_ramp_held_watchdog_successor_is_not_recovered_again_while_it_waits() {
        let (mut orch, _, snapshot) = lifecycle_fixture("boot-ramp-watchdog-successor.db").await;
        orch.boot_at = chrono::Utc::now().timestamp();
        let (starts, _backend) = install_claude_like(&orch);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        orch.db.local.execute_script(
            "UPDATE runtime_admission_requests SET state='queued', lease_owner=NULL, lease_expires_at=NULL WHERE request_id='req';
             INSERT INTO runtime_admission_requests(request_id,workspace_key,resource_lane,launch_key,claim_json,priority,enqueue_seq,state,lease_owner,lease_generation,lease_expires_at,created_at,updated_at) VALUES
                ('warm-1','private-runtime','lane','ordinary:warm-1','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,2,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-2','private-runtime','lane','ordinary:warm-2','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,3,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-3','private-runtime','lane','ordinary:warm-3','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,4,'active','ordinary-session-promoter',1,9999999999,1,1),
                ('warm-4','private-runtime','lane','ordinary:warm-4','{\"residentProcessUnits\":1,\"logicalStreamUnits\":1}',0,5,'active','ordinary-session-promoter',1,9999999999,1,1);
             INSERT INTO sessions(id,job_id,backend,status,sequence,created_at,updated_at)
               VALUES('predecessor-session','j','claude','open',2,1,1);
             INSERT INTO runs(id,project_id,issue_id,job_id,session_id,status,created_at,updated_at)
               VALUES('predecessor','p','i','j','predecessor-session','live',1,1);
             INSERT INTO turns(id,session_id,run_id,job_id,sequence,state,start_reason,created_at,updated_at)
               VALUES('predecessor-turn','predecessor-session','predecessor','j',1,'running','initial',1,1);",
        ).await.unwrap();
        for n in 1..=4 {
            orch.private_lanes.begin_warming(
                &format!("warm-run-{n}"),
                "lane",
                &format!("warm-{n}"),
                false,
            );
        }
        let identity = cairn_core::runs::watchdog_ledger::WatchdogIdentity {
            run_id: "predecessor".into(),
            session_id: "predecessor-session".into(),
            provider_turn_id: "provider-turn".into(),
            generation: "generation".into(),
        };
        cairn_core::runs::watchdog_ledger::arm_watchdog(
            &orch.db.local,
            cairn_core::runs::watchdog_ledger::NewWatchdogLease {
                identity: identity.clone(),
                runner_boot_id: "boot".into(),
                phase: cairn_core::runs::watchdog_ledger::WatchdogPhase::ProviderProgress,
                phase_deadline_at: 2,
                now: 1,
            },
            "provider silence".into(),
        )
        .await
        .unwrap();
        assert!(cairn_core::runs::watchdog_ledger::claim_watchdog_recovery(
            &orch.db.local,
            &identity,
            3,
        )
        .await
        .unwrap());
        assert!(
            cairn_core::runs::watchdog_ledger::record_pending_recovery_successor(
                &orch.db.local,
                &identity,
                3,
                "cold",
                "t",
            )
            .await
            .unwrap()
        );

        promote_and_settle(&orch);
        assert_eq!(started(&starts), 0);
        assert_eq!(request_state(&orch, "req").await.0, "queued");

        let report = cairn_core::runs::watchdog_reconciler::reconcile_watchdog_leases(
            &orch.db.local,
            cairn_core::runs::watchdog_reconciler::ReconcileScope::Periodic,
            chrono::Utc::now().timestamp() + 3_600,
            cairn_core::runs::watchdog_reconciler::DEFAULT_HEARTBEAT_GRACE_SECS,
            &orch,
        )
        .await
        .unwrap();
        assert_eq!(report.recovery_failed, 0, "{report:?}");
        assert_eq!(started(&starts), 0);
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='j'"
            )
            .await,
            "2",
            "no second successor run"
        );
        assert_eq!(request_state(&orch, "req").await.0, "queued");

        orch.private_lanes
            .release_warming("warm-run-1", "first_output");
        promote_until_started(&orch, "cold").await;
        assert_eq!(started(&starts), 1);
        let lease = cairn_core::runs::watchdog_ledger::get_watchdog_lease(
            &orch.db.local,
            "predecessor",
            "predecessor-session",
            "provider-turn",
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            lease.state,
            cairn_core::runs::watchdog_ledger::WatchdogLeaseState::Terminalized
        );
    }

    #[test]
    fn prepared_human_metadata_does_not_erase_rehydrated_credentials() {
        let slot = |n| cairn_models::subscription::testing::codex_slot(n, 1).slot_ref;
        let mut identity = cairn_core_base::identity::UserIdentity {
            user_id: "credential-owner".into(),
            email: "credential@example.com".into(),
            name: "Credential Owner".into(),
            claude_auth: Some(cairn_core::credentials::ClaudeAuth::ApiKey(slot(1))),
            codex_auth: Some(cairn_core::credentials::CodexAuth::ApiKey(slot(2))),
            github_token: Some(slot(3)),
        };

        apply_prepared_identity_metadata(
            &mut identity,
            cairn_core_base::storage::PreparedUserIdentity {
                user_id: "request-user".into(),
                email: "request@example.com".into(),
                name: "Request User".into(),
            },
        );

        assert_eq!(identity.user_id, "request-user");
        assert_eq!(identity.email, "request@example.com");
        assert_eq!(identity.name, "Request User");
        assert!(matches!(
            identity.claude_auth,
            Some(cairn_core::credentials::ClaudeAuth::ApiKey(ref held)) if *held == slot(1)
        ));
        assert!(matches!(
            identity.codex_auth,
            Some(cairn_core::credentials::CodexAuth::ApiKey(ref held)) if *held == slot(2)
        ));
        assert_eq!(identity.github_token, Some(slot(3)));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_deferred_stateless_start_that_fails_settles_its_run_and_returns_its_delivery() {
        let (orch, starts, _backend) =
            held_launch_fixture("stateless-deferral-start-fails.db", "claude").await;
        defer_stateless_launch(&orch, &starts).await;

        open_readiness_and_await_release(&orch).await;
        assert_eq!(started(&starts), 0, "the refused start reached no backend");
        let run = orch
            .db
            .local
            .query_opt(
                "SELECT status, exit_reason, error_message FROM runs WHERE id='cold'",
                (),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
            .unwrap();
        assert_eq!(
            (run.0.as_str(), run.1.as_deref()),
            ("crashed", Some("session_start_failed"))
        );
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t'").await,
            "failed"
        );
        assert!(delivery_returned(&orch, "j", "t").await);
        assert_eq!(
            orch.process_state.has_process("cold"),
            Some(false),
            "no process is left registered"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deferred_operator_delivery_refusal_is_recorded_on_the_cold_turn() {
        let (orch, starts, backend) =
            held_launch_fixture("stateless-deferred-open-refused.db", "openrouter").await;
        drop(backend);
        let reason = "deferred open refused this prompt";
        let receipt_reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let receipts = receipt_reads.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || {
                    Box::new(RegisterThenFailBackend {
                        reason,
                        receipt_reads: receipts.clone(),
                    })
                },
            );
        defer_stateless_launch(&orch, &starts).await;
        open_readiness_and_await_release(&orch).await;
        super::super::lifecycle::testing::assert_exact_delivery_refusal(&orch, "cold", "t", reason)
            .await;
        assert_eq!(started(&receipt_reads), 0);
        assert!(delivery_returned(&orch, "j", "t").await);
        assert_eq!(orch.process_state.has_process("cold"), Some(false));
    }

    #[derive(Clone, Copy)]
    enum Cutoff {
        BeforeInput { reaped: bool },
        AfterInput,
        Refused,
    }

    type Seen = Arc<Mutex<Vec<(String, String, String)>>>;

    struct CutOffBackend {
        cut: Arc<Mutex<std::collections::HashMap<String, Cutoff>>>,
        seen: Seen,
    }

    const CUT_OFF_TIMEOUT: &str = "Antigravity ACP `session/new` timed out after 30s";

    impl AgentBackend for CutOffBackend {
        fn name(&self) -> &str {
            "Claude"
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            let run_id = config.run_id.clone();
            let start = match &config.session_start {
                cairn_core::internal::backends::SessionStart::New { session_id } => {
                    format!("new:{session_id}")
                }
                cairn_core::internal::backends::SessionStart::Resume { backend_id, .. } => {
                    format!("resume:{backend_id}")
                }
                _ => "other".to_string(),
            };
            self.seen
                .lock()
                .unwrap()
                .push((run_id.clone(), config.prompt.clone(), start));
            orch.start_attempts.handshake_began(&run_id);
            let cut = self.cut.lock().unwrap().remove(&run_id);
            match cut {
                Some(Cutoff::BeforeInput { reaped }) => {
                    orch.start_attempts.handshake_timed_out(&run_id, reaped);
                    return Err(CUT_OFF_TIMEOUT.into());
                }
                Some(Cutoff::AfterInput) => {
                    orch.start_attempts.delivering_input(&run_id);
                    return Err(CUT_OFF_TIMEOUT.into());
                }
                Some(Cutoff::Refused) => return Err("Antigravity is signed out".into()),
                None => {}
            }
            orch.start_attempts.delivering_input(&run_id);
            orch.process_state
                .register_process(
                    run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some(config.session_start.session_id()),
                        None,
                    ),
                )
                .map_err(|error| error.to_string())?;
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn install_cut_off(orch: &Orchestrator, cuts: &[(&str, Cutoff)]) -> (Seen, impl Sized) {
        let cut = Arc::new(Mutex::new(
            cuts.iter()
                .map(|(run, cutoff)| (run.to_string(), *cutoff))
                .collect::<std::collections::HashMap<_, _>>(),
        ));
        let seen = Seen::default();
        let (held, recorded) = (cut.clone(), seen.clone());
        let backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                orch,
                move || {
                    Box::new(CutOffBackend {
                        cut: held.clone(),
                        seen: recorded.clone(),
                    })
                },
            );
        (seen, backend)
    }

    async fn run_end(orch: &Orchestrator, run: &str) -> (String, Option<String>, Option<String>) {
        orch.db
            .local
            .query_one(
                "SELECT status, exit_reason, start_phase FROM runs WHERE id=?1",
                (run.to_string(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap()
    }

    async fn successor_of(orch: &Orchestrator, predecessor: &str) -> Option<String> {
        orch.db
            .local
            .query_opt(
                "SELECT successor_run_id FROM host_offline_relaunches WHERE predecessor_run_id=?1 AND state='launched'",
                (predecessor.to_string(),),
                |row| row.text(0),
            )
            .await
            .unwrap()
    }

    async fn runs_of(orch: &Orchestrator, job: &str) -> String {
        text(
            orch,
            &format!("SELECT CAST(COUNT(*) AS TEXT) FROM runs WHERE job_id='{job}'"),
        )
        .await
    }

    async fn provider_holds(orch: &Orchestrator) -> String {
        text(
            orch,
            "SELECT CAST(COUNT(*) AS TEXT) FROM provider_limit_holds",
        )
        .await
    }

    fn delivered_body(prompt: &str) -> &str {
        let (header, body) = prompt
            .split_once("\n\n")
            .unwrap_or_else(|| panic!("no clock header on {prompt:?}"));
        let zone = format!(
            " ({}, UTC",
            cairn_core::internal::clock::host().timezone_name()
        );
        assert!(
            header.starts_with('[')
                && header.ends_with(']')
                && !header.contains('\n')
                && header.contains(&zone),
            "a well-formed clock header: {header:?}"
        );
        body
    }

    async fn promote_until_settled(orch: &Orchestrator, run: &str) {
        for _ in 0..200 {
            let promoting = orch.clone();
            tokio::task::spawn_blocking(move || promote_and_settle(&promoting))
                .await
                .unwrap();
            if run_end(orch, run).await.0 != "starting" {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        panic!("{run} never settled");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_start_cut_off_by_an_outage_waits_and_its_successor_replays_it_once() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-cut-off.db", roomy_gc()).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        let (seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        let hold = go_offline(&orch).await;
        promote_until_settled(&orch, "r1").await;

        assert_eq!(
            run_end(&orch, "r1").await,
            (
                "exited".into(),
                Some("host_offline".into()),
                Some("handshake".into())
            )
        );
        let successor = successor_of(&orch, "r1")
            .await
            .expect("one successor is owed and launched");
        assert_eq!(
            text(
                &orch,
                "SELECT state || ':' || run_id FROM turns WHERE id='t1'"
            )
            .await,
            format!("pending:{successor}"),
            "the turn and its input moved to the successor"
        );
        assert_eq!(
            text(&orch, "SELECT status FROM jobs WHERE id='j1'").await,
            "running"
        );
        let request = format!("ordinary-admission:{successor}");
        assert_eq!(request_state(&orch, &request).await.0, "queued");
        assert_eq!(
            wait_episode(&orch, &request).await,
            Some(hold.episode_id.clone()),
            "the successor waits for the route like any held launch"
        );
        assert_eq!(
            seen.lock().unwrap().len(),
            1,
            "nothing starts while offline"
        );
        assert_eq!(
            orch.process_state.has_process("r1"),
            Some(false),
            "no output of the cut-off start has a process to land through"
        );

        come_back(&orch).await;
        until_state(&orch, &request, &["active"]).await;
        settle(&orch).await;
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "the successor started once: {seen:?}");
        assert_eq!(seen[1].0, successor);
        assert_eq!(
            delivered_body(&seen[1].1),
            delivered_body(&seen[0].1),
            "the same input, sent once"
        );
        assert_eq!(seen[1].2, "new:s1", "a failed New opens a new conversation");
        assert_eq!(
            text(&orch, "SELECT state FROM turns WHERE id='t1'").await,
            "running"
        );
        assert_eq!(provider_holds(&orch).await, "0");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn only_a_reaped_timeout_before_input_during_an_outage_is_the_hosts() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-attribution.db", roomy_gc()).await;
        cairn_core_base::storage::host_network::begin_host_network_episode(
            &orch.db.local,
            "past",
            cairn_core_base::services::host_network::LOCAL_HOST,
            100,
            "no_route",
        )
        .await
        .unwrap();
        cairn_core_base::storage::host_network::end_host_network_episode(
            &orch.db.local,
            "past",
            200,
            "route",
        )
        .await
        .unwrap();
        let (_seen, _backend) = install_cut_off(
            &orch,
            &[
                ("r1", Cutoff::BeforeInput { reaped: true }),
                ("r2", Cutoff::AfterInput),
                ("r3", Cutoff::BeforeInput { reaped: false }),
                ("r4", Cutoff::Refused),
            ],
        );
        queue_launch(&orch, &snapshot, 1, "starting").await;
        promote_until_settled(&orch, "r1").await;

        go_offline(&orch).await;
        for n in 2..=4 {
            queue_launch(&orch, &snapshot, n, "starting").await;
            promote_until_settled(&orch, &format!("r{n}")).await;
        }
        for (run, phase) in [
            ("r1", "handshake"),
            ("r2", "input_delivery"),
            ("r3", "handshake"),
            ("r4", "handshake"),
        ] {
            assert_eq!(
                run_end(&orch, run).await,
                (
                    "crashed".into(),
                    Some("session_start_failed".into()),
                    Some(phase.into())
                ),
                "{run}"
            );
            assert_eq!(
                text(
                    &orch,
                    &format!("SELECT state FROM turns WHERE run_id='{run}'")
                )
                .await,
                "failed",
                "{run}"
            );
        }
        assert_eq!(
            text(
                &orch,
                "SELECT CAST(COUNT(*) AS TEXT) FROM host_offline_relaunches"
            )
            .await,
            "0"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owed_successor_launches_once_and_never_after_its_turn_settled() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-owed.db", roomy_gc()).await;
        let (_seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        let hold = go_offline(&orch).await;
        queue_launch(&orch, &snapshot, 1, "starting").await;
        promote_until_settled(&orch, "r1").await;
        assert!(successor_of(&orch, "r1").await.is_some());

        let attempt = cairn_core::internal::backends::start_attempt::StartAttempt {
            input_unconfirmed: None,
            login_unavailable: false,
            unavailable_account: None,
            input_refused: false,
            phase: cairn_core::internal::backends::start_attempt::StartPhase::Handshake,
            handshake_started_at: Some(chrono::Utc::now().timestamp()),
            handshake_timeout_reaped: Some(true),
        };
        let mut owed = Vec::new();
        for n in [2, 3] {
            let launch = queue_launch_with(
                &orch,
                &snapshot,
                n,
                "starting",
                cairn_core_base::storage::PreparedSessionStart::New {
                    session_id: format!("s{n}"),
                },
                None,
            )
            .await;
            owed.push(launch);
        }
        let (debtor, episode) = (orch.clone(), hold.episode_id.clone());
        tokio::task::spawn_blocking(move || {
            for launch in &owed {
                assert!(super::host_offline::owe_successor(
                    &debtor,
                    launch,
                    &episode,
                    CUT_OFF_TIMEOUT,
                    &attempt
                )
                .unwrap());
            }
        })
        .await
        .unwrap();
        orch.db
            .local
            .execute("UPDATE turns SET state='cancelled' WHERE id='t3'", ())
            .await
            .unwrap();

        let recovering = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::host_offline::launch_owed_successor(&recovering, "r1");
            cairn_core::execution::jobs::promote_private_lanes_for_test(&recovering);
            cairn_core::execution::jobs::promote_private_lanes_for_test(&recovering);
        })
        .await
        .unwrap();
        assert_eq!(runs_of(&orch, "j1").await, "2", "one successor for r1");
        assert!(successor_of(&orch, "r2").await.is_some());
        assert_eq!(runs_of(&orch, "j2").await, "2", "one successor for r2");
        assert_eq!(
            text(
                &orch,
                "SELECT state FROM host_offline_relaunches WHERE predecessor_run_id='r3'"
            )
            .await,
            "abandoned"
        );
        assert_eq!(runs_of(&orch, "j3").await, "1", "nothing launched for r3");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn an_owed_launch_that_no_longer_restores_fails_its_turn() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-unrestorable.db", roomy_gc()).await;
        let hold = go_offline(&orch).await;
        let attempt = cairn_core::internal::backends::start_attempt::StartAttempt {
            input_unconfirmed: None,
            login_unavailable: false,
            unavailable_account: None,
            input_refused: false,
            phase: cairn_core::internal::backends::start_attempt::StartPhase::Handshake,
            handshake_started_at: Some(chrono::Utc::now().timestamp()),
            handshake_timeout_reaped: Some(true),
        };
        let mut owed = Vec::new();
        for n in [1, 2] {
            owed.push(
                queue_launch_with(
                    &orch,
                    &snapshot,
                    n,
                    "starting",
                    cairn_core_base::storage::PreparedSessionStart::New {
                        session_id: format!("s{n}"),
                    },
                    None,
                )
                .await,
            );
            brief(&orch, &format!("r{n}"), &format!("t{n}"), &format!("j{n}")).await;
        }
        let (debtor, episode) = (orch.clone(), hold.episode_id.clone());
        tokio::task::spawn_blocking(move || {
            for launch in &owed {
                assert!(super::host_offline::owe_successor(
                    &debtor,
                    launch,
                    &episode,
                    CUT_OFF_TIMEOUT,
                    &attempt
                )
                .unwrap());
            }
        })
        .await
        .unwrap();
        orch.db
            .local
            .execute_script(
                "UPDATE host_offline_relaunches SET launch_json='not json' WHERE predecessor_run_id='r1';
                 UPDATE host_offline_relaunches SET launch_json=json_set(launch_json,'$.agent_config','no agent') WHERE predecessor_run_id='r2';",
            )
            .await
            .unwrap();

        let passing = orch.clone();
        tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::promote_private_lanes_for_test(&passing);
        })
        .await
        .unwrap();
        for n in [1, 2] {
            assert_eq!(
                text(
                    &orch,
                    &format!("SELECT state || ':' || (failure LIKE '%no longer restores%') FROM host_offline_relaunches WHERE predecessor_run_id='r{n}'")
                )
                .await,
                "failed:1",
                "r{n}"
            );
            assert_eq!(
                text(&orch, &format!("SELECT state FROM turns WHERE id='t{n}'")).await,
                "failed",
                "r{n}"
            );
            assert_eq!(
                runs_of(&orch, &format!("j{n}")).await,
                "1",
                "no successor run for r{n}"
            );
            assert!(
                delivery_returned(&orch, &format!("j{n}"), &format!("t{n}")).await,
                "r{n}'s attention goes back to its queue"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_cut_off_resume_resumes_its_conversation_and_touches_no_provider_state() {
        let (orch, snapshot) = empty_lane_fixture("host-offline-resume.db", roomy_gc()).await;
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        let account = orch
            .add_account(
                cairn_core::credentials::ApiProvider::Anthropic,
                "Claude".to_string(),
                cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None },
                None,
            )
            .unwrap();
        let windows = vec![cairn_models::types::usage::ProviderUsageWindow {
            id: "weekly".to_string(),
            label: "Current week".to_string(),
            scope: cairn_models::types::usage::ProviderUsageScope::Weekly,
            scope_target: None,
            used_percent: 20.0,
            remaining_percent: 80.0,
            resets_at: Some(i64::MAX),
            reset_at_text: None,
            window_duration_mins: None,
        }];
        orch.record_account_health(&account.id, windows.clone(), None)
            .unwrap();
        let health = |orch: &Orchestrator| {
            orch.provider_metadata()
                .unwrap()
                .unwrap()
                .store
                .accounts
                .into_iter()
                .find(|candidate| candidate.id == account.id)
                .unwrap()
                .health
                .unwrap()
        };
        let before = health(&orch);

        queue_launch_with(
            &orch,
            &snapshot,
            1,
            "starting",
            cairn_core_base::storage::PreparedSessionStart::Resume {
                session_id: "s1".into(),
                backend_id: "conv-1".into(),
            },
            None,
        )
        .await;
        let (seen, _backend) =
            install_cut_off(&orch, &[("r1", Cutoff::BeforeInput { reaped: true })]);
        go_offline(&orch).await;
        promote_until_settled(&orch, "r1").await;
        orch.apply_captured_account_usage(
            &account.id,
            cairn_models::types::usage::ProviderUsageSnapshot::error(
                "claude",
                "claude_usage_oauth",
                "error sending request: network is unreachable",
                None,
            ),
        )
        .unwrap();

        let successor = successor_of(&orch, "r1").await.expect("a successor");
        let (start, account_pin) = orch
            .db
            .local
            .query_one(
                "SELECT session_start_json, provider_account_id FROM prepared_ordinary_launches WHERE run_id=?1",
                (successor.clone(),),
                |row| Ok((row.text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap();
        assert!(start.contains("conv-1"), "{start}");
        assert_eq!(
            account_pin.as_deref(),
            Some(account.id.as_str()),
            "the successor's account is resolved by routing, not copied"
        );
        let after = health(&orch);
        assert_eq!(after.windows, before.windows);
        assert_eq!(after.blocked_until, before.blocked_until);
        assert!(after.held.is_none());
        assert_eq!(provider_holds(&orch).await, "0");

        come_back(&orch).await;
        until_state(
            &orch,
            &format!("ordinary-admission:{successor}"),
            &["active"],
        )
        .await;
        settle(&orch).await;
        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 2, "{seen:?}");
        assert_eq!(
            seen[1].2, "resume:conv-1",
            "a failed Resume resumes the same conversation"
        );
    }

    fn codex_subscription(account: &str) -> String {
        use base64::engine::general_purpose::URL_SAFE_NO_PAD;
        use base64::Engine;
        let exp = chrono::Utc::now().timestamp() + 3600;
        serde_json::json!({ "tokens": {
            "id_token": "id-live",
            "access_token": format!(
                "e30.{}.at-live",
                URL_SAFE_NO_PAD.encode(serde_json::json!({ "exp": exp }).to_string())
            ),
            "account_id": account,
        }})
        .to_string()
    }

    async fn codex_route_fixture(name: &str, token: &str) -> Orchestrator {
        cairn_core::security::secret_store::open_for_test();
        let (mut orch, _, _) = keyless_lifecycle_fixture(name).await;
        orch.startup_readiness = cairn_core::internal::orchestrator::StartupReadiness::pending();
        orch.subscriptions =
            Arc::new(cairn_models::subscription::testing::RenewingCodex::default());
        orch.db
            .local
            .execute_script(
                "DELETE FROM runtime_admission_requests WHERE request_id='req';
                 UPDATE sessions SET backend='codex' WHERE id='s';",
            )
            .await
            .unwrap();
        std::fs::create_dir_all(&orch.config_dir).unwrap();
        orch.add_account(
            cairn_core::credentials::ApiProvider::OpenAI,
            "Codex subscription".into(),
            cairn_core::credentials::ProviderAuth::OAuthToken {
                value: token.to_string(),
            },
            None,
        )
        .unwrap();
        orch
    }

    async fn enqueue_codex(orch: &Orchestrator) {
        enqueue_codex_start(
            orch,
            cairn_core::internal::backends::SessionStart::New {
                session_id: "s".into(),
            },
        )
        .await;
    }

    async fn enqueue_codex_start(
        orch: &Orchestrator,
        session_start: cairn_core::internal::backends::SessionStart,
    ) {
        let orch = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            let mut prepared = super::PreparedJob {
                launch_branch: None,
                resume_json: None,
                initial_input_is_operator: false,
                credential_access: cairn_core::credentials::CredentialAccess::PromptAllowed,
                login_account: None,
                job_id: "j".into(),
                project_id: "p".into(),
                run_id: "cold".into(),
                session_id: "s".into(),
                session_start,
                prompt: "queued hello".into(),
                job_model: Some(cairn_core::models::Model::from("gpt-5.4")),
                agent_config: None,
                artifact_schema_info: None,
                execution_id: Some("e".into()),
                turn_id: "t".into(),
                start_reason: cairn_core::models::TurnStartReason::FollowUp,
                origin: cairn_core_base::storage::LaunchOrigin::Background,
                launch_claim: Some(orch.claim_job_launch("j", "cold")),
            };
            super::enqueue_or_start(&orch, &mut prepared, None)
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!started, "a Codex launch is queued, not started inline");
    }

    #[derive(Debug, PartialEq)]
    struct RecordedRoute {
        route: Option<String>,
        reason: Option<String>,
        codex: bool,
        key: Option<String>,
        claim_key: Option<String>,
        state: String,
        enqueue_seq: i64,
    }

    async fn recorded_route(orch: &Orchestrator) -> RecordedRoute {
        orch.db
            .local
            .query_opt(
                "SELECT l.route, l.pool_ineligible_reason,
                        json_extract(l.runtime_capability_json,'$.provider')='codex',
                        json_extract(l.runtime_capability_json,'$.claim.serverInstanceKey'),
                        COALESCE(json_extract(r.claim_json,'$.serverInstanceKey'),
                                 json_extract(r.claim_json,'$.server_instance_key')),
                        r.state, r.enqueue_seq
                   FROM prepared_ordinary_launches l
                   JOIN runtime_admission_requests r ON r.request_id=l.request_id
                  WHERE l.run_id='cold'",
                (),
                |row| {
                    Ok(RecordedRoute {
                        route: row.opt_text(0)?,
                        reason: row.opt_text(1)?,
                        codex: row.i64(2)? == 1,
                        key: row.opt_text(3)?,
                        claim_key: row.opt_text(4)?,
                        state: row.text(5)?,
                        enqueue_seq: row.i64(6)?,
                    })
                },
            )
            .await
            .unwrap()
            .expect("run cold has an admitted launch")
    }

    async fn lease_and_start_cold(orch: &Orchestrator) -> bool {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests
                    SET state='leased', lease_owner='ordinary-session-promoter',
                        lease_generation=lease_generation+1, lease_expires_at=9999999999
                  WHERE launch_key='ordinary:cold' AND state='queued'",
                (),
            )
            .await
            .unwrap();
        let request_id = text(
            orch,
            "SELECT request_id FROM runtime_admission_requests WHERE launch_key='ordinary:cold'",
        )
        .await;
        let lease = cairn_core_base::storage::get_admission_request(&orch.db.local, &request_id)
            .await
            .unwrap()
            .unwrap();
        let snapshot =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&orch, lease, snapshot, None)
        })
        .await
        .unwrap()
        .unwrap()
    }

    fn codex_pool_key(orch: &Orchestrator, account_id: &str) -> String {
        cairn_core::internal::backends::codex::placement::pool_key(
            orch,
            &cairn_core::credentials::CodexAuth::ManagedLogin {
                account_id: account_id.to_string(),
            },
            cairn_core::credentials::CredentialAccess::PromptAllowed,
        )
        .unwrap()
    }

    async fn session_pool_key(orch: &Orchestrator) -> String {
        let account = text(orch, "SELECT account_id FROM sessions WHERE id='s'").await;
        codex_pool_key(orch, &account)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_on_a_named_account_with_a_live_socket_is_admitted_pooled() {
        let token = codex_subscription("chatgpt-pool");
        let orch = codex_route_fixture("codex-route-pooled.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();

        enqueue_codex(&orch).await;

        let key = session_pool_key(&orch).await;
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(key.clone()),
                claim_key: Some(key),
                state: "queued".into(),
                enqueue_seq: 1,
            }
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_that_cannot_pool_is_admitted_dedicated_with_its_reason() {
        for (name, socket_live, host, reason) in [
            ("codex-route-no-socket.db", false, None, "no_lineage_socket"),
            (
                "codex-route-windows.db",
                true,
                Some((false, true)),
                "windows",
            ),
            (
                "codex-route-executor.db",
                true,
                Some((true, false)),
                "executor_placed",
            ),
        ] {
            let orch = codex_route_fixture(name, &codex_subscription("chatgpt-pool")).await;
            if socket_live {
                orch.run_bearers.mark_callback_socket_live();
            }
            let _host = host.map(|(unix, runner_resident)| {
                cairn_core::internal::backends::codex::placement::test_host::set(
                    &orch,
                    unix,
                    runner_resident,
                )
            });

            enqueue_codex(&orch).await;

            assert_eq!(
                recorded_route(&orch).await,
                RecordedRoute {
                    route: Some("dedicated".into()),
                    reason: Some(reason.into()),
                    codex: true,
                    key: None,
                    claim_key: None,
                    state: "queued".into(),
                    enqueue_seq: 1,
                },
                "{reason}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_readmitted_codex_launch_records_each_new_route_in_its_place() {
        let token = codex_subscription("chatgpt-pool");
        let mut orch = codex_route_fixture("codex-route-readmitted.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();
        enqueue_codex(&orch).await;
        let key = session_pool_key(&orch).await;
        let admitted = recorded_route(&orch).await;
        assert_eq!(admitted.route.as_deref(), Some("pooled"));
        assert_eq!(admitted.key.as_deref(), Some(key.as_str()));

        orch.run_bearers =
            Arc::new(cairn_core::internal::callback::run_bearer::RunBearerBook::default());
        assert!(!lease_and_start_cold(&orch).await, "nothing started");
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("dedicated".into()),
                reason: Some("no_lineage_socket".into()),
                codex: true,
                key: None,
                claim_key: None,
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            },
            "re-admitted dedicated in its place"
        );

        orch.run_bearers.mark_callback_socket_live();
        assert!(!lease_and_start_cold(&orch).await, "nothing started");
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(key.clone()),
                claim_key: Some(key),
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            },
            "re-admitted pooled in its place"
        );
        assert_ne!(
            orch.process_state.has_process("cold"),
            Some(true),
            "a re-admission starts nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_readmission_racing_the_enqueue_keeps_its_route() {
        let token = codex_subscription("chatgpt-pool");
        let orch = codex_route_fixture("codex-route-race.db", &token).await;
        orch.run_bearers.mark_callback_socket_live();
        exclusive_ddl(&orch, "CREATE TABLE first_route(route TEXT, reason TEXT)").await;
        exclusive_ddl(
            &orch,
            "CREATE TRIGGER readmit_on_publish AFTER INSERT ON prepared_ordinary_launches
             BEGIN
               INSERT INTO first_route(route, reason)
                 VALUES (NEW.route, NEW.pool_ineligible_reason);
               UPDATE prepared_ordinary_launches
                  SET route='dedicated', pool_ineligible_reason='no_lineage_socket'
                WHERE request_id=NEW.request_id;
             END",
        )
        .await;

        enqueue_codex(&orch).await;

        let recorded = recorded_route(&orch).await;
        assert_eq!(
            (recorded.route.as_deref(), recorded.reason.as_deref()),
            (Some("dedicated"), Some("no_lineage_socket")),
            "the re-admission's route stands"
        );
        assert!(recorded.codex);
        assert_eq!(
            text(
                &orch,
                "SELECT group_concat(COALESCE(route,'NULL') || '/' || COALESCE(reason,'NULL'))
                   FROM first_route"
            )
            .await,
            "pooled/NULL",
            "the row exists only with its route"
        );
    }

    #[derive(Clone)]
    struct SeenStart {
        identity: Option<cairn_core_base::identity::RuntimeIdentity>,
        session_start: String,
    }

    type SeenIdentities = Arc<std::sync::Mutex<Vec<SeenStart>>>;

    struct IdentityBackend {
        name: &'static str,
        seen: SeenIdentities,
    }

    impl AgentBackend for IdentityBackend {
        fn name(&self) -> &str {
            self.name
        }
        fn is_available(&self) -> Result<(), String> {
            Ok(())
        }
        fn discover_models(&self) -> Result<Vec<DiscoveredModel>, String> {
            Ok(Vec::new())
        }
        fn serves(
            &self,
            _: &cairn_core::internal::orchestrator::Orchestrator,
            _: Option<&str>,
        ) -> Vec<cairn_models::types::catalog::ServedVerb> {
            Vec::new()
        }
        fn start_session(
            &self,
            config: SessionConfig,
            orch: &Orchestrator,
            _admitted: cairn_core::internal::backends::Admitted,
        ) -> Result<(), String> {
            self.seen.lock().unwrap().push(SeenStart {
                identity: config.identity.clone(),
                session_start: format!("{:?}", config.session_start),
            });
            orch.process_state
                .register_process(
                    config.run_id.clone(),
                    cairn_core::internal::agent_process::process::RunHandle::test_handle(
                        Some("s"),
                        Some("j"),
                    ),
                )
                .map_err(|error| error.to_string())?;
            orch.process_state.begin_turn(&config.run_id, "t");
            Ok(())
        }
        fn supports_resume(&self) -> bool {
            true
        }
        fn supports_warm_processes(&self) -> bool {
            true
        }
    }

    fn record_identities(
        orch: &Orchestrator,
        name: &'static str,
    ) -> (
        SeenIdentities,
        cairn_core::internal::orchestrator::session::OrchestratorTestSessionBackend,
    ) {
        let seen = SeenIdentities::default();
        let recorder = seen.clone();
        let guard =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                orch,
                move || {
                    Box::new(IdentityBackend {
                        name,
                        seen: recorder.clone(),
                    })
                },
            );
        (seen, guard)
    }

    fn claude_account(
        orch: &Orchestrator,
        label: &str,
        auth: cairn_core::credentials::ProviderAuth,
    ) -> String {
        orch.add_account(
            cairn_core::credentials::ApiProvider::Anthropic,
            label.into(),
            auth,
            None,
        )
        .unwrap()
        .id
    }

    fn claude_profile() -> cairn_core::credentials::ProviderAuth {
        cairn_core::credentials::ProviderAuth::ClaudeProfile { oauth: None }
    }

    async fn pins(orch: &Orchestrator) -> (Option<String>, Option<String>) {
        orch.db
            .local
            .query_opt(
                "SELECT s.account_id, l.provider_account_id
                   FROM sessions s JOIN prepared_ordinary_launches l ON l.session_id=s.id
                  WHERE s.id='s' AND l.run_id='cold'",
                (),
                |row| Ok((row.opt_text(0)?, row.opt_text(1)?)),
            )
            .await
            .unwrap()
            .unwrap()
    }

    async fn fresh_auth(
        orch: &Orchestrator,
        provider: cairn_core::credentials::RoutedProvider,
        model: Option<&'static str>,
    ) -> String {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let identity =
                cairn_core::internal::orchestrator::session::resolve_routed_session_identity(
                    &orch,
                    provider,
                    "s",
                    Some("p"),
                    model,
                    None,
                )
                .ok()
                .flatten()
                .expect("a fresh launch routes");
            auth_of(&Some(identity))
        })
        .await
        .unwrap()
    }

    fn auth_of(identity: &Option<cairn_core_base::identity::RuntimeIdentity>) -> String {
        let identity = identity.as_ref().expect("the backend received an identity");
        format!("{:?} {:?}", identity.claude_auth, identity.codex_auth)
    }

    async fn admit_pinned_claude(
        orch: &Orchestrator,
        request: cairn_core_base::storage::AdmissionRequest,
        snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        pinned: &str,
        reason: cairn_core::models::TurnStartReason,
    ) -> (Result<bool, String>, SeenIdentities) {
        admit_claude(orch, request, snapshot, pinned, Some(pinned), reason).await
    }

    async fn admit_claude(
        orch: &Orchestrator,
        request: cairn_core_base::storage::AdmissionRequest,
        mut snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        pinned: &str,
        prepared_on: Option<&str>,
        reason: cairn_core::models::TurnStartReason,
    ) -> (Result<bool, String>, SeenIdentities) {
        orch.db
            .local
            .execute(
                "UPDATE sessions SET account_id=?1 WHERE id='s'",
                (pinned.to_string(),),
            )
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET current_turn_id='t' WHERE id='j'", ())
            .await
            .unwrap();
        snapshot.reason = reason;
        snapshot.provider_account_id = prepared_on.map(str::to_string);
        cairn_core_base::storage::persist_prepared_ordinary_launch(&orch.db.local, snapshot)
            .await
            .unwrap();
        let prepared =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, "req")
                .await
                .unwrap()
                .unwrap();
        let (seen, _backend) = record_identities(orch, "Claude");
        let admitting = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&admitting, request, prepared, None)
        })
        .await
        .unwrap();
        (started, seen)
    }

    async fn no_supply_hold(orch: &Orchestrator) -> bool {
        cairn_attention::wakes::provider_limits::active_supply_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .is_none()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_account_cannot_serve_starts_on_another_subscription() {
        for (name, reason, unplaced, removed) in [
            (
                "reroute-removed-follow-up.db",
                cairn_core::models::TurnStartReason::FollowUp,
                false,
                true,
            ),
            (
                "reroute-removed-unplaced-cold-start.db",
                cairn_core::models::TurnStartReason::Initial,
                true,
                true,
            ),
            (
                "reroute-exhausted.db",
                cairn_core::models::TurnStartReason::FollowUp,
                false,
                false,
            ),
        ] {
            let (orch, request, snapshot) = lifecycle_fixture(name).await;
            if unplaced {
                orch.db
                    .local
                    .execute("UPDATE jobs SET recipe_node_id=NULL WHERE id='j'", ())
                    .await
                    .unwrap();
            }
            let gone = claude_account(&orch, "Gone", claude_profile());
            let other = claude_account(&orch, "Other", claude_profile());
            if removed {
                orch.remove_account(&gone).unwrap();
            } else {
                orch.record_account_health(
                    &gone,
                    Vec::new(),
                    Some(cairn_core::credentials::AccountBlock::Declared(
                        4_102_444_800,
                    )),
                )
                .unwrap();
            }

            let (started, seen) =
                admit_pinned_claude(&orch, request, snapshot, &gone, reason).await;

            assert_eq!(started, Ok(true), "{name}");
            assert_eq!(
                pins(&orch).await,
                (Some(other.clone()), Some(other.clone())),
                "{name}: the session and the queued row name the account it runs on"
            );
            assert!(no_supply_hold(&orch).await, "{name}");
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "{name}");
            assert_eq!(
                auth_of(&seen[0].identity),
                fresh_auth(&orch, cairn_core::credentials::RoutedProvider::Claude, None).await,
                "{name}: admission runs it where a fresh launch would"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_rerouted_native_resume_starts_as_an_unpinned_launch_of_it_would() {
        let mut starts = Vec::new();
        for (name, prepared_on_gone) in [
            ("reroute-native-resume-admitted.db", true),
            ("reroute-native-resume-fresh.db", false),
        ] {
            let (orch, request, mut snapshot) = lifecycle_fixture(name).await;
            snapshot.session_start = cairn_core_base::storage::PreparedSessionStart::Resume {
                session_id: "s".into(),
                backend_id: "native-conversation".into(),
            };
            let gone = claude_account(&orch, "Gone", claude_profile());
            let other = claude_account(&orch, "Other", claude_profile());
            orch.remove_account(&gone).unwrap();

            let (started, seen) = admit_claude(
                &orch,
                request,
                snapshot,
                &gone,
                prepared_on_gone.then_some(gone.as_str()),
                cairn_core::models::TurnStartReason::FollowUp,
            )
            .await;

            assert_eq!(started, Ok(true), "{name}");
            assert_eq!(pins(&orch).await.0, Some(other.clone()), "{name}");
            let replacement = {
                let orch = orch.clone();
                let other = other.clone();
                tokio::task::spawn_blocking(move || {
                    orch.resolve_available_routed_account(
                        cairn_core::credentials::RoutedProvider::Claude,
                        Some("p"),
                        &other,
                        None,
                    )
                })
                .await
                .unwrap()
            };
            let seen = seen.lock().unwrap().clone();
            assert_eq!(seen.len(), 1, "{name}");
            assert_eq!(
                auth_of(&seen[0].identity),
                auth_of(&replacement),
                "{name}: it runs on the replacement account"
            );
            starts.push(seen[0].session_start.clone());
        }
        assert_eq!(
            starts[0],
            format!(
                "{:?}",
                cairn_core::internal::backends::SessionStart::Resume {
                    session_id: "s".into(),
                    backend_id: "native-conversation".into(),
                }
            )
        );
        assert_eq!(
            starts[0], starts[1],
            "the re-routed launch resumes the same native conversation an unpinned launch does"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_last_subscription_left_starts_on_the_api_key() {
        let (orch, request, snapshot) =
            keyless_lifecycle_fixture("reroute-claude-api-key.db").await;
        let gone = claude_account(&orch, "Gone", claude_profile());
        claude_account(
            &orch,
            "Key",
            cairn_core::credentials::ProviderAuth::ApiKey {
                value: "sk-ant-reroute".into(),
            },
        );
        orch.remove_account(&gone).unwrap();

        let (started, seen) = admit_pinned_claude(
            &orch,
            request,
            snapshot,
            &gone,
            cairn_core::models::TurnStartReason::FollowUp,
        )
        .await;

        assert_eq!(started, Ok(true));
        assert!(no_supply_hold(&orch).await);
        let seen = seen.lock().unwrap().clone();
        assert!(matches!(
            seen[0]
                .identity
                .as_ref()
                .and_then(|identity| identity.claude_auth.as_ref()),
            Some(cairn_core::credentials::ClaudeAuth::ApiKey(_))
        ));
        assert_eq!(
            pins(&orch).await,
            (Some(gone.clone()), Some(gone)),
            "the API-key fallback pins nothing"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_queued_launch_whose_explicit_account_cannot_serve_still_holds() {
        let (orch, request, snapshot) = lifecycle_fixture("reroute-explicit.db").await;
        let chosen = claude_account(&orch, "Chosen", claude_profile());
        claude_account(&orch, "Other", claude_profile());
        orch.record_account_health(
            &chosen,
            Vec::new(),
            Some(cairn_core::credentials::AccountBlock::Declared(
                4_102_444_800,
            )),
        )
        .unwrap();
        let policy = serde_json::json!({
            "agents": {"builder": {"providerAccount": {"account": chosen}}}
        })
        .to_string();
        orch.db
            .local
            .execute("UPDATE executions SET snapshot=?1 WHERE id='e'", (policy,))
            .await
            .unwrap();
        orch.db
            .local
            .execute("UPDATE jobs SET agent_config_id='builder' WHERE id='j'", ())
            .await
            .unwrap();

        let (started, seen) = admit_pinned_claude(
            &orch,
            request,
            snapshot,
            &chosen,
            cairn_core::models::TurnStartReason::FollowUp,
        )
        .await;

        assert_eq!(
            started,
            Err(format!(
                "prepared ordinary launch account {chosen} is no longer available for claude"
            ))
        );
        assert!(
            !no_supply_hold(&orch).await,
            "the explicit account's supply holds it"
        );
        assert!(seen.lock().unwrap().is_empty());
        assert_eq!(pins(&orch).await, (Some(chosen.clone()), Some(chosen)));
    }

    async fn codex_account_gone_after_enqueue(
        name: &str,
        socket_live: bool,
        replacement: cairn_core::credentials::ProviderAuth,
    ) -> (Orchestrator, String, String) {
        let token = codex_subscription("chatgpt-pool");
        let orch = codex_route_fixture(name, &token).await;
        if socket_live {
            orch.run_bearers.mark_callback_socket_live();
        }
        enqueue_codex(&orch).await;
        let gone = text(&orch, "SELECT account_id FROM sessions WHERE id='s'").await;
        let other = orch
            .add_account(
                cairn_core::credentials::ApiProvider::OpenAI,
                "Replacement".into(),
                replacement,
                None,
            )
            .unwrap()
            .id;
        orch.remove_account(&gone).unwrap();
        (orch, gone, other)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_pooled_codex_launch_whose_account_left_is_readmitted_on_the_new_shard() {
        let (orch, gone, other) = codex_account_gone_after_enqueue(
            "reroute-codex-pooled.db",
            true,
            cairn_core::credentials::ProviderAuth::OAuthToken {
                value: codex_subscription("chatgpt-other"),
            },
        )
        .await;
        let old_key = codex_pool_key(&orch, &gone);
        let admitted = recorded_route(&orch).await;
        assert_eq!(admitted.key, Some(old_key.clone()));
        let (seen, _backend) = record_identities(&orch, "Codex");

        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let old_server = slot
            .as_ref()
            .expect("admitted onto the old account's pool")
            .server_id()
            .to_string();
        assert!(
            !start_cold(&orch, lease, snapshot, slot).await,
            "re-admitted, not started"
        );

        let new_key = codex_pool_key(&orch, &other);
        assert_eq!(
            recorded_route(&orch).await,
            RecordedRoute {
                route: Some("pooled".into()),
                reason: None,
                codex: true,
                key: Some(new_key.clone()),
                claim_key: Some(new_key.clone()),
                state: "queued".into(),
                enqueue_seq: admitted.enqueue_seq,
            }
        );
        assert_eq!(
            pins(&orch).await,
            (Some(other.clone()), Some(other.clone()))
        );
        assert!(no_supply_hold(&orch).await);
        assert_ne!(
            orch.codex_pool.reserve_slot(&old_key).server_id(),
            old_server,
            "the old account's pending shard lost its last ticket, so it is gone"
        );
        assert!(seen.lock().unwrap().is_empty());

        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let new_server = slot
            .as_ref()
            .expect("re-admitted onto the replacement account's pool")
            .concrete_key();
        assert!(new_server.starts_with(&new_key), "{new_server}");
        assert!(start_cold(&orch, lease, snapshot, slot).await, "started");

        let seen = seen.lock().unwrap().clone();
        assert_eq!(seen.len(), 1);
        assert!(matches!(
            seen[0].identity.as_ref().and_then(|identity| identity.codex_auth.as_ref()),
            Some(cairn_core::credentials::CodexAuth::ManagedLogin { account_id }) if *account_id == other
        ));
        assert_eq!(
            recorded_route(&orch).await.claim_key,
            Some(new_server),
            "its claim is the replacement shard's"
        );
        assert_eq!(orch.process_state.has_process("cold"), Some(true));
    }

    async fn lease_cold_with_slot(
        orch: &Orchestrator,
    ) -> (
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
        Option<cairn_core::internal::backends::codex::pool::SlotTicket>,
    ) {
        let (lease, snapshot, slot) = pin_cold(orch).await;
        let slot = match slot {
            super::SharedSlot::Pinned(slot) => Some(slot),
            super::SharedSlot::NotPooled => None,
            _ => panic!("the lease keeps its slot"),
        };
        (lease, snapshot, slot)
    }

    async fn seed_builder_execution_snapshot(orch: &Orchestrator) {
        let execution_snapshot = serde_json::json!({
            "recipe": {
                "id": "r", "name": "R", "description": null, "trigger": "manual",
                "nodes": [
                    {"id": "builder", "nodeType": "agent", "name": "Builder", "position": {"x": 0.0, "y": 0.0}}
                ],
                "edges": []
            },
            "agents": {}, "skills": {},
            "triggerContext": {"issueId": "i", "projectId": "p", "triggerType": "manual"},
            "delegatedPackets": [], "createdAt": 1
        })
        .to_string();
        orch.db
            .local
            .execute(
                "UPDATE executions SET snapshot=?1 WHERE id='e'",
                [execution_snapshot],
            )
            .await
            .unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn continue_starts_a_gated_initial_recipe_launch_on_its_selected_model() {
        use super::super::node_selection::tests::{serve_claude_and_codex, two_makers};
        use cairn_attention::wakes::provider_limits::{HoldKind, SupplyRefusal};
        use cairn_core::internal::orchestrator::wakes::{self};
        use cairn_models::managed::{codex::CODEX, testing::installed_release};

        let token = codex_subscription("chatgpt-pool");
        let mut orch = codex_route_fixture("codex-gated-initial.db", &token).await;
        let root = tempfile::tempdir().unwrap();
        let mut runtime = orch.models_runtime().clone();
        runtime.managed.codex = Arc::new(installed_release(&CODEX, root.path(), "exit 0"));
        orch.set_models_runtime_for_test(runtime);
        serve_claude_and_codex(&orch, two_makers());
        seed_builder_execution_snapshot(&orch).await;
        let db = orch.db.local.clone();
        db.execute_script(
            "UPDATE executions SET snapshot=json_set(snapshot,
                '$.recipe.nodes[0].agentConfig',
                json_object('agentConfigId','builder','models',json_array('codex/gpt-5.6-sol')),
                '$.agents.builder',
                json_object('id','builder','name','Builder','description','','prompt','Run the recipe',
                    'tools',json_array(),'models',json_array('codex/gpt-5.6-sol'))) WHERE id='e';
             UPDATE jobs SET agent_config_id='builder', current_turn_id='t' WHERE id='j';
             UPDATE turns SET start_reason='initial' WHERE id='t';",
        )
        .await
        .unwrap();

        let selecting = orch.clone();
        let selection_db = db.clone();
        let job =
            cairn_core::execution::jobs::persistence::load_job(db.clone(), "j".into(), "test job")
                .await
                .unwrap();
        let selection = tokio::task::spawn_blocking(move || {
            use cairn_core::execution::jobs::node_selection::{
                select_job_model, store_job_model_selection,
            };
            select_job_model(&selecting, &selection_db, &job).unwrap();
            let mut selection = selecting.job_selection("j").unwrap().unwrap();
            assert_eq!(selection.chosen.backend, "codex");
            selection.extras.reasoning_effort = Some("high".into());
            store_job_model_selection(&selection_db, "j", &selection).unwrap();
            selection
        })
        .await
        .unwrap();

        let reason = "Codex pool placement kept changing before launch";
        let held = cairn_attention::wakes::provider_limits::arm_operator_supply_hold(
            &db,
            SupplyRefusal {
                job_id: "j".into(),
                kind: HoldKind::Launch,
                backend: "codex".into(),
                run_id: Some("cold".into()),
                turn_id: Some("t".into()),
                refusal: cairn_models::types::supply::CapacityRefusal {
                    subject: "codex/gpt-5.6-sol".into(),
                    reason: reason.into(),
                    retry_at: None,
                    retry_account: None,
                },
                now: orch.services.clock.now(),
            },
            None,
        )
        .await
        .unwrap();
        assert!(!held.releasable());
        assert!(wakes::settle_supply_held_start(&orch, &db, "j", reason)
            .await
            .unwrap());

        let starts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counted = starts.clone();
        let _backend =
            cairn_core::internal::orchestrator::session::install_orchestrator_test_session_backend(
                &orch,
                move || Box::new(CountingBackend(counted.clone())),
            );
        orch.run_bearers.mark_callback_socket_live();
        set_ceiling(&orch, 1);
        let continuing = orch.clone();
        let run = tokio::task::spawn_blocking(move || {
            cairn_core::execution::jobs::continue_job_impl(
                cairn_core::execution::jobs::WakeCause::Operator,
                &continuing,
                "j",
                None,
                None,
                None,
            )
        })
        .await
        .unwrap()
        .unwrap();
        assert_eq!(
            db.query_opt(
                "SELECT model, json_extract(runtime_capability_json, '$.provider'),
                        json_extract(agent_config_json, '$.extras.reasoningEffort')
                   FROM prepared_ordinary_launches WHERE run_id=?1",
                (run.id.clone(),),
                |row| Ok((row.text(0)?, row.text(1)?, row.opt_text(2)?)),
            )
            .await
            .unwrap(),
            Some(("gpt-5.6-sol".into(), "codex".into(), Some("high".into())))
        );
        let reading = orch.clone();
        let retained = tokio::task::spawn_blocking(move || reading.node_selection("e", "builder"))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(retained, Some(selection));
        orch.mark_startup_recovery_ready();
        promote_until_started(&orch, &run.id).await;
        assert_eq!(started(&starts), 1);
    }

    async fn codex_resume_fixture(name: &str) -> (Orchestrator, String) {
        let token = codex_subscription("chatgpt-pool");
        let mut orch = codex_route_fixture(name, &token).await;
        let mut runtime = orch.models_runtime().clone();
        runtime.host = Arc::new(cairn_core::internal::orchestrator::models::testing::InertHost);
        orch.set_models_runtime_for_test(runtime);
        orch.run_bearers.mark_callback_socket_live();
        orch.db
            .local
            .execute_script(
                "UPDATE sessions SET backend_id='target' WHERE id='s';
                 UPDATE jobs SET current_turn_id='t', model='gpt-5.4' WHERE id='j';",
            )
            .await
            .unwrap();
        enqueue_codex_start(
            &orch,
            cairn_core::internal::backends::SessionStart::Resume {
                session_id: "s".into(),
                backend_id: "target".into(),
            },
        )
        .await;
        let key = session_pool_key(&orch).await;
        assert_eq!(
            recorded_route(&orch).await.claim_key.as_deref(),
            Some(key.as_str())
        );
        (orch, key)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn codex_lease_returns_do_not_spend_the_pool_replacement_budget() {
        use cairn_core_base::storage::{
            continue_prepared_pool_launch,
            host_network::{
                begin_host_network_episode, end_host_network_episode, return_lease_for_host_network,
            },
            park_prepared_ordinary_launch, reap_expired_admissions, requeue_orphaned_admissions,
            transition_admission,
        };

        let (orch, key) = codex_resume_fixture("codex-returned-lease.db").await;
        let db = &orch.db.local;
        for returned_by in ["queue", "restart", "expiry", "offline", "park"] {
            let (lease, _, slot) = lease_cold_with_slot(&orch).await;
            let slot = slot.expect("each lease reserves a fresh slot");
            assert_eq!(
                recorded_route(&orch).await.claim_key,
                Some(slot.concrete_key())
            );
            drop(slot);
            match returned_by {
                "queue" => assert!(transition_admission(
                    db,
                    &lease.request_id,
                    lease.lease_owner.as_deref().unwrap(),
                    lease.lease_generation,
                    "leased",
                    "queued",
                    10,
                )
                .await
                .unwrap()),
                "restart" => assert_eq!(
                    requeue_orphaned_admissions(db, &lease.workspace_key, None, 10)
                        .await
                        .unwrap(),
                    1
                ),
                "expiry" => assert_eq!(
                    reap_expired_admissions(db, lease.lease_expires_at.unwrap() + 1)
                        .await
                        .unwrap(),
                    1
                ),
                "offline" => {
                    begin_host_network_episode(db, "offline", "test-host", 10, "test")
                        .await
                        .unwrap();
                    assert!(return_lease_for_host_network(
                        db,
                        &lease.request_id,
                        lease.lease_owner.as_deref().unwrap(),
                        lease.lease_generation,
                        "offline",
                        10,
                    )
                    .await
                    .unwrap());
                    assert!(end_host_network_episode(db, "offline", 11, "test")
                        .await
                        .unwrap());
                }
                "park" => {
                    assert!(park_prepared_ordinary_launch(
                        db,
                        &lease.request_id,
                        lease.lease_generation,
                        "pool_drift",
                        "test",
                        10,
                    )
                    .await
                    .unwrap());
                    assert!(
                        continue_prepared_pool_launch(db, &lease.workspace_key, "cold")
                            .await
                            .unwrap()
                            .is_some()
                    );
                }
                _ => unreachable!(),
            }
            assert_eq!(
                recorded_route(&orch).await.claim_key.as_deref(),
                Some(key.as_str())
            );
        }
        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let placement = cairn_core::internal::backends::OrdinaryPlacement {
            server_instance_key: Some(key.clone()),
            pool_ineligible_reason: None,
        };
        assert!(!super::admission_drifted(&lease, slot.as_ref(), &placement));
        assert_eq!(snapshot.runtime_capability.pool_replacements, 0);

        let identity = key
            .rsplit_once("@codex-")
            .map_or(key.as_str(), |(id, _)| id);
        let changed = cairn_core::internal::backends::OrdinaryPlacement {
            server_instance_key: Some(cairn_core::internal::backends::codex::pool::versioned_key(
                identity,
                Some("999.0.0"),
            )),
            pool_ineligible_reason: None,
        };
        assert!(super::admission_drifted(&lease, slot.as_ref(), &changed));
        drop(slot);
        let request_id = lease.request_id.clone();
        let starting = orch.clone();
        assert_eq!(
            tokio::task::spawn_blocking(move || {
                let lock = starting.job_launch_lock("j");
                super::readmit(
                    &starting,
                    &starting.db.local,
                    &lease,
                    &snapshot,
                    "codex",
                    changed,
                    lock.lock().unwrap(),
                )
            })
            .await
            .unwrap(),
            Ok(false)
        );
        let next = cairn_core_base::storage::get_prepared_ordinary_launch(db, &request_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(next.runtime_capability.pool_replacements, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn codex_resume_pins_a_draining_owner_and_readmits_if_it_is_lost() {
        use cairn_core::internal::backends::codex::pool::{
            testing::recording_server_on, AttachmentKind,
        };
        let (orch, key) = codex_resume_fixture("codex-resume-owner-loss.db").await;
        let (owner, _stream, _) = recording_server_on(&orch.codex_pool, &key);
        let (attached, _) = owner
            .attach_for_test(
                "target",
                AttachmentKind::Session,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        let other = owner.reserve_for_test("other").unwrap();
        drop(attached);
        assert!(owner.settle_releases(std::time::Duration::from_secs(5)));
        owner.drain_for_test();
        assert!(!orch.codex_pool.joinable_keys().contains(&key));

        let before = recorded_route(&orch).await;
        let (lease, snapshot, slot) = lease_cold_with_slot(&orch).await;
        let slot = slot.expect("resume pins a shared server");
        assert!(slot.is_loaded_owner());
        assert_eq!(slot.server_id(), owner.id());
        assert_eq!(
            recorded_route(&orch).await.claim_key,
            Some(slot.concrete_key())
        );

        let starting = orch.clone();
        let started = tokio::task::spawn_blocking(move || {
            use cairn_core::internal::backends::codex::backend_impl::BEFORE_ACQUIRE_SHARD;
            BEFORE_ACQUIRE_SHARD.with(|hook| {
                hook.replace(Some(Box::new(move || owner.lose_channel_for_test())));
            });
            let started = super::start_leased_for_test(&starting, lease, snapshot, Some(slot));
            assert!(BEFORE_ACQUIRE_SHARD.with(|hook| hook.borrow_mut().take().is_none()));
            started
        })
        .await
        .unwrap()
        .unwrap();
        assert!(!started);
        let after = recorded_route(&orch).await;
        assert_eq!(after.state, "queued");
        assert_eq!(after.enqueue_seq, before.enqueue_seq);
        assert_eq!(after.claim_key, Some(key));
        assert!(no_supply_hold(&orch).await);
        let replacements = orch
            .db
            .local
            .query_one(
                "SELECT json_extract(runtime_capability_json, '$.pool_replacements')
                   FROM prepared_ordinary_launches WHERE run_id='cold'",
                (),
                |row| row.i64(0),
            )
            .await
            .unwrap();
        assert_eq!(replacements, 1);
        drop(other);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn codex_resume_with_the_wrong_credential_holds_without_consuming_attention() {
        use cairn_attention::wakes::provider_limits::active_provider_hold;
        use cairn_core::internal::backends::codex::pool::{
            testing::recording_server_on, AttachmentKind,
        };
        use cairn_core::internal::orchestrator::wakes::release_on_supply_change;
        let (orch, key) = codex_resume_fixture("codex-resume-wrong-credential.db").await;
        seed_builder_execution_snapshot(&orch).await;
        let other_key = codex_pool_key(&orch, "acc-other");
        assert_ne!(key, other_key);
        let (owner, _stream, _) = recording_server_on(&orch.codex_pool, &other_key);
        let (attached, _) = owner
            .attach_for_test(
                "target",
                AttachmentKind::Session,
                None,
                None,
                Default::default(),
            )
            .unwrap();
        drop(attached);
        assert!(owner.settle_releases(std::time::Duration::from_secs(5)));
        let push = brief(&orch, "cold", "t", "j").await;
        assert!(!delivery_returned(&orch, "j", "t").await);

        let (_, _, slot) = pin_cold(&orch).await;
        assert!(matches!(slot, super::SharedSlot::Replaced));
        let hold = active_provider_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .expect("ownership hold");
        assert!(delivery_returned(&orch, "j", "t").await);
        let now = orch.services.clock.now();
        assert!(!release_on_supply_change(&orch, &hold, now).await.unwrap());

        owner.lose_channel_for_test();
        let hold = active_provider_hold(&orch.db.local, "j")
            .await
            .unwrap()
            .expect("still held");
        assert!(release_on_supply_change(&orch, &hold, now).await.unwrap());
        assert!(no_supply_hold(&orch).await);
        let successor = text(&orch, "SELECT current_turn_id FROM jobs WHERE id='j'").await;
        assert_ne!(successor, "t");
        let carrying_turn = orch
            .db
            .local
            .query_text(
                "SELECT e.turn_id FROM attention_pushes p JOIN events e ON e.id=p.delivered_event_id
                  WHERE p.id=?1 AND e.event_type='attention:briefing'",
                (push,),
            )
            .await
            .unwrap();
        assert_eq!(carrying_turn, Some(successor));
    }

    async fn pin_cold(
        orch: &Orchestrator,
    ) -> (
        cairn_core_base::storage::AdmissionRequest,
        cairn_core_base::storage::PreparedOrdinaryLaunch,
        super::SharedSlot,
    ) {
        orch.db
            .local
            .execute(
                "UPDATE runtime_admission_requests
                    SET state='leased', lease_owner='ordinary-session-promoter',
                        lease_generation=lease_generation+1, lease_expires_at=9999999999
                  WHERE launch_key='ordinary:cold' AND state='queued'",
                (),
            )
            .await
            .unwrap();
        let request_id = text(
            orch,
            "SELECT request_id FROM runtime_admission_requests WHERE launch_key='ordinary:cold'",
        )
        .await;
        let mut lease =
            cairn_core_base::storage::get_admission_request(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let mut snapshot =
            cairn_core_base::storage::get_prepared_ordinary_launch(&orch.db.local, &request_id)
                .await
                .unwrap()
                .unwrap();
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            let room =
                cairn_core_base::storage::SharedServerRoom::new(orch.codex_pool.joinable_keys());
            let slot = super::pin_shared_slot(&orch, &mut lease, &mut snapshot, &room).unwrap();
            (lease, snapshot, slot)
        })
        .await
        .unwrap()
    }

    async fn start_cold(
        orch: &Orchestrator,
        lease: cairn_core_base::storage::AdmissionRequest,
        snapshot: cairn_core_base::storage::PreparedOrdinaryLaunch,
        slot: Option<cairn_core::internal::backends::codex::pool::SlotTicket>,
    ) -> bool {
        let orch = orch.clone();
        tokio::task::spawn_blocking(move || {
            super::start_leased_for_test(&orch, lease, snapshot, slot)
        })
        .await
        .unwrap()
        .unwrap()
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_codex_launch_whose_last_subscription_left_starts_on_the_api_key() {
        let (orch, gone, _) = codex_account_gone_after_enqueue(
            "reroute-codex-api-key.db",
            false,
            cairn_core::credentials::ProviderAuth::ApiKey {
                value: "sk-openai-reroute".into(),
            },
        )
        .await;
        let (seen, _backend) = record_identities(&orch, "Codex");

        assert!(lease_and_start_cold(&orch).await, "started on the key");

        let seen = seen.lock().unwrap().clone();
        assert!(matches!(
            seen[0]
                .identity
                .as_ref()
                .and_then(|identity| identity.codex_auth.as_ref()),
            Some(cairn_core::credentials::CodexAuth::ApiKey(_))
        ));
        assert_eq!(pins(&orch).await, (Some(gone.clone()), Some(gone)));
        assert!(no_supply_hold(&orch).await);
    }
}
