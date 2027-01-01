mod tests {
    use cairn_common::authorization::{
        AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet, AuthorityContext,
        AuthorityDecision, AuthorityInstrument, AuthorityLifetimeKind, AuthorityMutation,
        AuthorityPrincipal, AuthorityProvenance, AuthorityReason, AuthorityRequest,
    };
    use cairn_core::internal::authorization::*;

    async fn actor(name: &str) -> AuthorityActor {
        let db = cairn_core_base::storage::migrated_test_db(name).await;
        AuthorityActor {
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            context: AuthorityContext {
                audience: Some(AuthorityAudience::workspace(WORKSPACE_ID)),
                run_id: Some("run-1".to_string()),
                turn_id: Some("turn-1".to_string()),
                session_id: Some("sess-1".to_string()),
                request_id: None,
                actor: None,
            },
            db: std::sync::Arc::new(db),
        }
    }

    fn fingerprint(digest: &str) -> cairn_common::authorization::McpConfigFingerprint {
        cairn_common::authorization::McpConfigFingerprint {
            algorithm: "sha256".to_string(),
            encoding_version: 1,
            digest: digest.to_string(),
        }
    }

    fn mcp_request(server: &str, mutation: AuthorityMutation) -> AuthorityRequest {
        mcp_request_with(server, mutation, "config-a")
    }

    fn mcp_request_with(
        server: &str,
        mutation: AuthorityMutation,
        digest: &str,
    ) -> AuthorityRequest {
        normalize::workspace_mcp_write(WORKSPACE_ID, server, mutation, fingerprint(digest)).unwrap()
    }

    fn issue(request: &AuthorityRequest, lifetime: AuthorityLifetimeKind) -> GrantIssue {
        GrantIssue {
            request: request.clone(),
            principal: AuthorityPrincipal {
                node_uri: Some("cairn://p/cairn/1/1/builder".to_string()),
                run_id: Some("run-1".to_string()),
                agent_id: Some("build".to_string()),
                ..Default::default()
            },
            audience: AuthorityAudience::workspace(WORKSPACE_ID),
            lifetime,
            request_id: Some("perm-1".to_string()),
            turn_id: Some("turn-1".to_string()),
            session_id: Some("sess-1".to_string()),
            expires_at: None,
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".to_string(),
                ..Default::default()
            },
            constraints: AuthorityConstraintSet::for_approval(
                request,
                request.bind_act().as_ref(),
                lifetime,
            )
            .expect("a fixture request names everything its approval binds"),
        }
    }

    fn settings_value(value: serde_json::Value) -> AuthorityRequest {
        normalize::workspace_settings_section_write(WORKSPACE_ID, "models", &value).unwrap()
    }

    #[tokio::test]
    async fn a_once_grant_for_one_settings_value_does_not_cover_another() {
        let actor = actor("authz-once-value.db").await;
        let shown = settings_value(serde_json::json!({"pools": {"fast": ["a"]}}));
        let other = settings_value(serde_json::json!({"pools": {"fast": ["b"]}}));
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Once))
            .await
            .unwrap();

        assert_eq!(
            gate(&actor, &other).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        assert_eq!(
            authorize(&actor, &other).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        assert!(authorize(&actor, &shown).await.unwrap().is_allowed());
    }

    #[tokio::test]
    async fn a_once_grant_for_one_mcp_configuration_does_not_cover_another() {
        let actor = actor("authz-once-mcp.db").await;
        let shown = mcp_request_with("linear", AuthorityMutation::Update, "config-a");
        let other = mcp_request_with("linear", AuthorityMutation::Update, "config-b");
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Once))
            .await
            .unwrap();
        assert!(!authorize(&actor, &other).await.unwrap().is_allowed());
        assert!(authorize(&actor, &shown).await.unwrap().is_allowed());
    }

    #[tokio::test]
    async fn a_once_grant_that_binds_no_act_is_asked_about_again() {
        let actor = actor("authz-once-legacy.db").await;
        let request = settings_value(serde_json::json!(1));
        let mut legacy = issue(&request, AuthorityLifetimeKind::Once);
        legacy.constraints =
            AuthorityConstraintSet::new(vec![AuthorityConstraint::MutationModes {
                modes: request.mutation.into_iter().collect(),
            }]);
        issue_grant(&actor.db, legacy).await.unwrap();
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
    }

    #[tokio::test]
    async fn a_once_grant_with_a_scrubbed_act_binding_is_asked_about_again() {
        let actor = actor("authz-once-scrubbed.db").await;
        let request = settings_value(serde_json::json!({"api_key": "sk-dummy"}));
        let mut scrubbed = issue(&request, AuthorityLifetimeKind::Once);
        scrubbed.constraints = AuthorityConstraintSet::parse(&format!(
            r#"{{"version":{},"constraints":[
                {{"constraint":"mutation_modes","modes":["update"]}},
                {{"constraint":"exact_act","digest":{{"algorithm":"sha256","encoding_version":1,"digest":""}}}}
            ]}}"#,
            cairn_common::authorization::AUTHORITY_MODEL_VERSION
        ))
        .unwrap();
        issue_grant(&actor.db, scrubbed).await.unwrap();
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );
    }

    #[tokio::test]
    async fn a_standing_grant_covers_every_value_of_its_section() {
        let actor = actor("authz-standing-value.db").await;
        let shown = settings_value(serde_json::json!(1));
        issue_grant(&actor.db, issue(&shown, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        for value in [serde_json::json!(1), serde_json::json!(2)] {
            assert!(authorize(&actor, &settings_value(value))
                .await
                .unwrap()
                .is_allowed());
        }
    }

    #[tokio::test]
    async fn the_turn_anchor_comes_from_the_durable_row() {
        let db = cairn_core_base::storage::migrated_test_db("authz-turn-anchor.db").await;
        db.write(|conn| {
            Box::pin(async move {
                conn.execute(
                    "INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, \
                     updated_at) VALUES ('p','default','P','p','/tmp',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO jobs(id, project_id, status, created_at, updated_at) \
                     VALUES ('j','p','running',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO runs(id, job_id, status, session_id, created_at, updated_at) \
                     VALUES ('run-1','j','live','sess-1',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "INSERT INTO turns(id, session_id, run_id, job_id, sequence, state, \
                     start_reason, created_at, updated_at) \
                     VALUES ('turn-successor','sess-1','run-1','j',2,'running',\
                     'permission_response',1,1)",
                    (),
                )
                .await?;
                conn.execute(
                    "UPDATE jobs SET current_turn_id = 'turn-successor' WHERE id = 'j'",
                    (),
                )
                .await?;
                Ok(())
            })
        })
        .await
        .expect("seed the run and its owning job");

        assert_eq!(
            durable_turn_for_run(&db, "run-1").await.as_deref(),
            Some("turn-successor")
        );
        assert_eq!(durable_turn_for_run(&db, "run-missing").await, None);
    }

    #[tokio::test]
    async fn ordinary_work_is_direct_and_leaves_no_authorization_trace() {
        let actor = actor("authz-direct.db").await;
        let project = AuthorityRequest::new(
            cairn_common::authorization::AuthorityScope::new(
                cairn_common::authorization::AuthorityPlace::Project {
                    project_id: "proj".to_string(),
                },
                cairn_common::authorization::AuthorityAction::Write,
            ),
            AuthorityMutation::Update,
            "edit the project".to_string(),
        );
        assert_eq!(
            gate(&actor, &project).await.unwrap(),
            AuthorityDecision::Direct
        );
        assert_eq!(
            authorize(&actor, &project).await.unwrap(),
            AuthorityDecision::Direct
        );
        assert!(recent_decisions(&actor.db, 10).await.unwrap().is_empty());
    }

    #[tokio::test]
    async fn a_boundary_asks_then_a_standing_grant_authorizes_it_repeatedly() {
        let actor = actor("authz-standing.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);

        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
        let prompted = recent_decisions(&actor.db, 10).await.unwrap();
        assert_eq!(prompted.len(), 1);
        assert_eq!(prompted[0].outcome, "approval_required");
        assert_eq!(prompted[0].reason, "workspace_tool_capability");
        assert!(prompted[0].grant_id.is_none());

        let decision_actor = cairn_common::identity::PrincipalRef::Agent {
            node: "cairn://p/cairn/1/1/builder".to_string(),
            run_id: Some("run-1".to_string()),
        };
        let appearance_snapshot: cairn_common::identity::AppearanceSnapshot =
            serde_json::from_value(serde_json::json!({
                "principal": decision_actor,
                "transport": "resource_patch",
                "address": {
                    "kind": "resource",
                    "node": "cairn://p/cairn/1/1/builder"
                },
                "verification": {
                    "method": "node_session",
                    "status": "verified",
                    "issuer": null,
                    "subject": null,
                    "session": "run-1",
                    "credential_ref": null,
                    "strength": "authenticated-node-session",
                    "verified_at": 1
                },
                "at": 1,
                "sequence": null,
                "delegation": [],
                "terminal_represented": null
            }))
            .unwrap();
        let mut grant_issue = issue(&request, AuthorityLifetimeKind::Standing);
        grant_issue.provenance.decision_actor = Some(decision_actor.clone());
        grant_issue.provenance.appearance_snapshot = Some(appearance_snapshot.clone());
        let grant = issue_grant(&actor.db, grant_issue).await.unwrap();

        for _ in 0..2 {
            let decision = authorize(&actor, &request).await.unwrap();
            assert_eq!(
                decision,
                AuthorityDecision::AllowedByGrant {
                    grant_id: grant.id.clone(),
                    reason: AuthorityReason::WorkspaceToolCapability,
                }
            );
        }
        let cited = events_citing(&actor.db, &grant.id).await.unwrap();
        assert_eq!(cited.len(), 2);
        assert!(cited
            .iter()
            .all(|event| event.outcome == "allowed_by_grant"));
        assert!(cited
            .iter()
            .all(|event| event.decision_actor.as_ref() == Some(&decision_actor)));
        assert!(cited
            .iter()
            .all(|event| event.appearance_snapshot.as_ref() == Some(&appearance_snapshot)));
    }

    #[tokio::test]
    async fn an_instrument_never_crosses_a_boundary_even_with_a_standing_grant() {
        let mut actor = actor("authz-instrument.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        actor.principal = AuthorityPrincipal {
            actor: Some(cairn_common::identity::PrincipalRef::Machine {
                device_id: "device-1".to_string(),
            }),
            instrument: Some(AuthorityInstrument::Page {
                page: "cairn://p/cairn/t/pages/board".to_string(),
                version: 1,
                owner: "cairn://p/cairn/t".to_string(),
            }),
            ..Default::default()
        };
        for decision in [
            gate(&actor, &request).await.unwrap(),
            authorize(&actor, &request).await.unwrap(),
        ] {
            assert_eq!(
                decision,
                AuthorityDecision::Forbidden(AuthorityReason::WorkspaceToolCapability)
            );
        }
    }

    #[test]
    fn principal_json_round_trips_with_and_without_the_typed_actor() {
        let legacy =
            r#"{"node_uri":"cairn://p/cairn/1/1/builder","run_id":"run-1","agent_id":"build"}"#;
        let decoded: AuthorityPrincipal = serde_json::from_str(legacy).unwrap();
        assert_eq!(decoded.actor, None);
        assert_eq!(decoded.instrument, None);
        assert_eq!(serde_json::to_string(&decoded).unwrap(), legacy);

        let page = AuthorityPrincipal {
            actor: Some(cairn_common::identity::PrincipalRef::Human {
                issuer: "https://auth.example".to_string(),
                subject: "user-1".to_string(),
                organization: None,
            }),
            instrument: Some(AuthorityInstrument::Page {
                page: "cairn://p/cairn/t/pages/board".to_string(),
                version: 3,
                owner: "cairn://p/cairn/t".to_string(),
            }),
            ..Default::default()
        };
        let json = serde_json::to_value(&page).unwrap();
        assert_eq!(json["actor"]["kind"], "human");
        assert_eq!(
            json["instrument"],
            serde_json::json!({"kind": "page", "page": "cairn://p/cairn/t/pages/board", "version": 3, "owner": "cairn://p/cairn/t"})
        );
        assert_eq!(
            serde_json::from_value::<AuthorityPrincipal>(json).unwrap(),
            page
        );
    }

    #[tokio::test]
    async fn revoking_a_standing_grant_restores_the_prompt() {
        let actor = actor("authz-revoke.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let grant = issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();
        assert!(gate(&actor, &request).await.unwrap().is_allowed());

        assert!(revoke_grant(&actor.db, &grant.id, Some("mitch"))
            .await
            .unwrap());
        assert_eq!(
            gate(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_once_grant_authorizes_exactly_one_mutation() {
        let actor = actor("authz-once.db").await;
        let request = mcp_request("linear", AuthorityMutation::Create);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Once))
            .await
            .unwrap();

        assert!(gate(&actor, &request).await.unwrap().is_allowed());
        assert!(gate(&actor, &request).await.unwrap().is_allowed());

        assert!(authorize(&actor, &request).await.unwrap().is_allowed());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_turn_grant_stops_at_the_turn_boundary() {
        let mut actor = actor("authz-turn.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Turn))
            .await
            .unwrap();
        assert!(authorize(&actor, &request).await.unwrap().is_allowed());

        actor.context.turn_id = Some("turn-2".to_string());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_session_grant_survives_the_turn_but_not_the_session() {
        let mut actor = actor("authz-session.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&request, AuthorityLifetimeKind::Session))
            .await
            .unwrap();

        actor.context.turn_id = Some("turn-9".to_string());
        assert!(authorize(&actor, &request).await.unwrap().is_allowed());

        actor.context.session_id = Some("sess-2".to_string());
        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_grant_authorizes_only_the_mutation_the_operator_was_shown() {
        let actor = actor("authz-narrow.db").await;
        let reconfigure = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(
            &actor.db,
            issue(&reconfigure, AuthorityLifetimeKind::Standing),
        )
        .await
        .unwrap();

        assert!(authorize(&actor, &reconfigure).await.unwrap().is_allowed());
        let remove = mcp_request("linear", AuthorityMutation::Delete);
        assert_eq!(
            authorize(&actor, &remove).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_grant_for_one_tool_never_authorizes_another() {
        let actor = actor("authz-other-tool.db").await;
        let linear = mcp_request("linear", AuthorityMutation::Update);
        issue_grant(&actor.db, issue(&linear, AuthorityLifetimeKind::Standing))
            .await
            .unwrap();

        let github = mcp_request("github", AuthorityMutation::Update);
        assert_eq!(
            authorize(&actor, &github).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn capability_bearing_settings_ask_while_preferences_stay_direct() {
        let actor = actor("authz-settings.db").await;
        let models = normalize::workspace_settings_write(WORKSPACE_ID, "models").unwrap();
        assert_eq!(
            gate(&actor, &models).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceSettingsCapability)
        );

        let keybinds = normalize::workspace_settings_write(WORKSPACE_ID, "keybinds").unwrap();
        assert_eq!(
            gate(&actor, &keybinds).await.unwrap(),
            AuthorityDecision::Direct
        );

        let unknown = normalize::workspace_settings_write(WORKSPACE_ID, "futureThing").unwrap();
        assert_eq!(
            gate(&actor, &unknown).await.unwrap(),
            AuthorityDecision::ApprovalRequired(
                AuthorityReason::UnclassifiedWorkspaceSettingsSection
            )
        );
    }

    #[tokio::test]
    async fn an_expired_standing_grant_stops_authorizing() {
        let actor = actor("authz-expiry.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let mut spec = issue(&request, AuthorityLifetimeKind::Standing);
        spec.expires_at = Some(1);
        issue_grant(&actor.db, spec).await.unwrap();

        assert_eq!(
            authorize(&actor, &request).await.unwrap(),
            AuthorityDecision::ApprovalRequired(AuthorityReason::WorkspaceToolCapability)
        );
    }

    #[tokio::test]
    async fn a_lifetime_whose_anchor_is_missing_is_refused_not_downgraded() {
        let actor = actor("authz-anchor.db").await;
        let request = mcp_request("linear", AuthorityMutation::Update);
        let mut spec = issue(&request, AuthorityLifetimeKind::Session);
        spec.session_id = None;
        assert!(issue_grant(&actor.db, spec).await.is_err());
    }
}
