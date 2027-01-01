mod tests {
    use cairn_common::authorization::{
        AuthorityAction, AuthorityAudience, AuthorityConstraint, AuthorityConstraintSet,
        AuthorityGrant, AuthorityLifetime, AuthorityPlace, AuthorityPrincipal, AuthorityProvenance,
        AuthorityScope,
    };
    use cairn_common::identity::PrincipalRef;
    use cairn_core::internal::authorization::revoke::{check_holder, Revoker};

    fn grant(lifetime: AuthorityLifetime, principal: AuthorityPrincipal) -> AuthorityGrant {
        AuthorityGrant {
            id: "g".into(),
            scope: AuthorityScope::new(
                AuthorityPlace::WorkspaceSettings {
                    workspace_id: "default".into(),
                    section: "tools".into(),
                },
                AuthorityAction::Write,
            ),
            principal,
            audience: AuthorityAudience::workspace("default"),
            lifetime,
            constraints: AuthorityConstraintSet::default(),
            provenance: AuthorityProvenance {
                issuer: "operator_prompt".into(),
                ..Default::default()
            },
            created_at: 1,
            expires_at: None,
            consumed_at: None,
            revoked_at: None,
            lapsed_at: None,
        }
    }

    fn run_principal(run: &str) -> AuthorityPrincipal {
        AuthorityPrincipal {
            node_uri: Some(format!("cairn://p/demo/1/1/{run}")),
            run_id: Some(run.into()),
            ..Default::default()
        }
    }

    fn run(run: &str) -> Revoker {
        Revoker {
            run_id: Some(run.into()),
            node_uri: Some(format!("cairn://p/demo/1/1/{run}")),
            actor: None,
            acting_thread: None,
        }
    }

    fn thread_run(run: &str, thread: &str) -> Revoker {
        Revoker {
            acting_thread: Some(thread.into()),
            ..self::run(run)
        }
    }

    fn thread_bound(lifetime: AuthorityLifetime, thread: &str) -> AuthorityGrant {
        let mut grant = grant(lifetime, run_principal("run-a"));
        grant.constraints = AuthorityConstraintSet::new(vec![AuthorityConstraint::ActingThread {
            thread_id: thread.into(),
        }]);
        grant
    }

    #[test]
    fn a_thread_bound_grant_is_its_threads() {
        for lifetime in anchored().into_iter().chain([AuthorityLifetime::Standing]) {
            let anchored = !matches!(lifetime, AuthorityLifetime::Standing);
            let grant = thread_bound(lifetime, "t-judgment");
            assert_eq!(
                check_holder("g", &grant, &thread_run("run-z", "t-judgment")),
                Ok(())
            );
            check_holder("g", &grant, &thread_run("run-b", "t-ui")).unwrap_err();
            assert_eq!(
                check_holder("g", &grant, &run("run-a")).is_ok(),
                anchored,
                "a standing grant's run is provenance, not a holder"
            );
            assert!(check_holder("g", &grant, &Revoker::default()).is_err());
        }
    }

    fn client(id: &str) -> PrincipalRef {
        PrincipalRef::External {
            provider: "cairn".into(),
            namespace: "served-api-client".into(),
            id: id.into(),
        }
    }

    fn anchored() -> [AuthorityLifetime; 3] {
        [
            AuthorityLifetime::Once {
                request_id: "req".into(),
            },
            AuthorityLifetime::Turn {
                turn_id: "turn".into(),
            },
            AuthorityLifetime::Session {
                session_id: "session".into(),
            },
        ]
    }

    #[test]
    fn a_run_revokes_its_own_once_turn_and_session_grants() {
        for lifetime in anchored() {
            let grant = grant(lifetime, run_principal("run-a"));
            assert_eq!(check_holder("g", &grant, &run("run-a")), Ok(()));
        }
    }

    #[test]
    fn another_run_is_refused_and_told_whose_grant_it_is() {
        for lifetime in anchored() {
            let grant = grant(lifetime, run_principal("run-a"));
            check_holder("g", &grant, &run("run-b")).unwrap_err();
        }
    }

    #[test]
    fn an_unbound_standing_grant_is_refused_to_every_caller() {
        let grant = grant(AuthorityLifetime::Standing, run_principal("run-a"));
        for caller in [run("run-a"), run("run-b"), Revoker::default()] {
            check_holder("g", &grant, &caller).unwrap_err();
        }
        assert!(check_holder("g", &grant, &Revoker::default())
            .unwrap_err()
            .contains("This caller is a caller with no run"));
    }

    #[test]
    fn an_actor_bound_standing_grant_is_its_actors_alone() {
        let grant = grant(
            AuthorityLifetime::Standing,
            AuthorityPrincipal {
                actor: Some(client("cli_dig")),
                ..Default::default()
            },
        );
        let dig = Revoker {
            actor: Some(client("cli_dig")),
            ..Default::default()
        };
        let sitrep = Revoker {
            actor: Some(client("cli_sitrep")),
            ..Default::default()
        };
        assert_eq!(check_holder("g", &grant, &dig), Ok(()));
        check_holder("g", &grant, &sitrep).unwrap_err();
        assert!(check_holder("g", &grant, &run("run-a")).is_err());
    }

    #[test]
    fn an_anchored_grant_with_no_run_is_the_operators() {
        let grant = grant(
            AuthorityLifetime::Session {
                session_id: "s".into(),
            },
            AuthorityPrincipal::default(),
        );
        assert!(check_holder("g", &grant, &Revoker::default()).is_err());
    }
}
