use super::*;

fn drive_domain_to_bound(
    db: &Arc<LocalDb>,
    check_name: &str,
    input_hash: &str,
    scopes: &InfraScopes,
    write_scope: &str,
) {
    for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
        assert!(matches!(
            claim_check_execution(db.clone(), "project-a", check_name, input_hash, scopes).unwrap(),
            CheckExecutionClaim::Clear { .. }
        ));
        let mut failure =
            failing_result("project-a", input_hash, check_name, Some("infrastructure"));
        failure.environment_fingerprint = write_scope.to_string();
        store_check_result(db.clone(), failure).unwrap();
    }
}
fn platform_scopes(platforms: &[&str]) -> InfraScopes {
    let platforms: Vec<String> = platforms.iter().map(|os| os.to_string()).collect();
    InfraScopes {
        platform_heads: InfraScopes::platform_heads_for("job-test", "commit-test", &platforms),
        ..InfraScopes::head_only("job-test", "commit-test")
    }
}
#[tokio::test]
async fn stalls_are_bounded_per_platform() {
    let db = cache_db().await;
    let scopes = platform_scopes(&["linux", "macos"]);
    let macos = scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("macos"));
    drive_domain_to_bound(&db, "rust", "input-a", &scopes, &macos);

    let claim = claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap();
    let CheckExecutionClaim::Clear {
        avoid_platforms, ..
    } = claim
    else {
        panic!("one bounded platform must not suppress the request: {claim:?}");
    };
    assert_eq!(avoid_platforms, vec!["macos".to_string()]);
    assert!(
        get_suppressed_check_result(db.clone(), "project-a", "rust", "input-a", &scopes)
            .unwrap()
            .is_none()
    );

    let linux = scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("linux"));
    let mut failure = failing_result("project-a", "input-a", "rust", Some("infrastructure"));
    failure.environment_fingerprint = linux.clone();
    store_check_result(db.clone(), failure).unwrap();
    for _ in 1..OBSERVED_INFRA_FAILURE_BOUND {
        assert!(matches!(
            claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap(),
            CheckExecutionClaim::Clear { .. }
        ));
        let mut failure = failing_result("project-a", "input-a", "rust", Some("infrastructure"));
        failure.environment_fingerprint = linux.clone();
        store_check_result(db.clone(), failure).unwrap();
    }
    let CheckExecutionClaim::Suppressed(suppressed) =
        claim_check_execution(db.clone(), "project-a", "rust", "input-a", &scopes).unwrap()
    else {
        panic!("every platform bounded suppresses the request");
    };
    assert_eq!(suppressed.domain, InfraRepairDomain::HeadOnPlatform);
    let platforms: Vec<_> = suppressed
        .scopes
        .iter()
        .map(|scope| scope.platform.as_deref())
        .collect();
    assert_eq!(platforms, vec![Some("linux"), Some("macos")]);
}
#[test]
fn a_qualified_platform_head_is_charged_only_by_its_architecture() {
    let scopes = platform_scopes(&["linux/x86_64", "macos"]);
    let charged =
        |platform| scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some(platform));
    assert_eq!(
        charged("linux/x86_64"),
        infra_platform_head_scope("job-test", "commit-test", "linux/x86_64")
    );
    assert_eq!(charged("linux/aarch64"), scopes.head);
    assert_eq!(
        charged("macos/aarch64"),
        infra_platform_head_scope("job-test", "commit-test", "macos")
    );
}
#[test]
fn a_platform_head_is_charged_and_cleared_only_by_its_own_platform() {
    let head_only = InfraScopes::head_only("job-test", "commit-test");
    assert_eq!(
        head_only.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("macos")),
        head_only.head
    );
    let scopes = platform_scopes(&["linux", "macos"]);
    assert_eq!(
        scopes.scope_for(InfraRepairDomain::HeadOnPlatform, None, Some("windows")),
        scopes.head,
        "a platform the request does not count is not a counter to charge"
    );
    assert_eq!(
        scopes.verdict_scopes(None, Some("linux")),
        vec![
            scopes.head.clone(),
            infra_platform_head_scope("job-test", "commit-test", "linux"),
        ]
    );
}
fn machine_scopes(commit: &str, machines: &[(&str, &str)]) -> InfraScopes {
    InfraScopes {
        head: infra_suppression_scope("job-test", commit),
        fleet: Some(infra_fleet_scope("healthy-fleet")),
        environments: machines
            .iter()
            .map(|(id, digest)| ((*id).to_string(), infra_env_scope(digest)))
            .collect(),
        platform_heads: Vec::new(),
        fleet_blind: Vec::new(),
        lane_breaker: false,
    }
}
async fn fleet_streak(db: &Arc<LocalDb>, input_hash: &str, digest: &str) -> i64 {
    let scope = infra_fleet_scope(digest);
    let input_hash = input_hash.to_string();
    db.read(move |conn| {
        let scope = scope.clone();
        let input_hash = input_hash.clone();
        Box::pin(async move {
            let mut rows = conn
                .query(
                    "SELECT infra_failure_streak FROM check_result_cache
                          WHERE input_hash = ?1 AND environment_fingerprint = ?2",
                    (input_hash.as_str(), scope.as_str()),
                )
                .await?;
            Ok(rows.next().await?.map_or(0, |row| row.i64(0).unwrap_or(0)))
        })
    })
    .await
    .unwrap()
}
#[tokio::test]
async fn an_avoided_environment_stays_avoided_across_commits() {
    let db = cache_db().await;
    let fleet = |commit: &str| {
        machine_scopes(
            commit,
            &[("machine-a", "a-broken"), ("machine-b", "b-healthy")],
        )
    };
    drive_domain_to_bound(
        &db,
        "rust",
        "ih-rust",
        &fleet("commit-a"),
        &infra_env_scope("a-broken"),
    );

    for commit in ["commit-a", "commit-b"] {
        let claim =
            claim_check_execution(db.clone(), "project-a", "rust", "ih-rust", &fleet(commit))
                .unwrap();
        let CheckExecutionClaim::Clear { avoid, .. } = claim else {
            panic!("{commit}: a healthy machine remains, so the check must still run");
        };
        assert_eq!(
            avoid,
            vec!["machine-a".to_string()],
            "{commit}: the broken machine stays avoided; a commit is not its repair"
        );
    }

    let repaired = machine_scopes(
        "commit-b",
        &[("machine-a", "a-repaired"), ("machine-b", "b-healthy")],
    );
    let claim = claim_check_execution(db, "project-a", "rust", "ih-rust", &repaired).unwrap();
    let CheckExecutionClaim::Clear { avoid, .. } = claim else {
        panic!("a repaired machine must be usable again");
    };
    assert!(
        avoid.is_empty(),
        "a changed repair identity hands the machine a fresh budget"
    );
}
#[tokio::test]
async fn a_healthy_machines_verdict_does_not_certify_a_broken_one() {
    let db = cache_db().await;
    let fleet = machine_scopes(
        "commit-test",
        &[("machine-a", "a-broken"), ("machine-b", "b-healthy")],
    );
    drive_domain_to_bound(
        &db,
        "rust",
        "input-rust",
        &fleet,
        &infra_env_scope("a-broken"),
    );

    let cleared = fleet.verdict_scopes(Some("machine-b"), None);
    assert_eq!(
        cleared,
        vec![
            fleet.head.clone(),
            infra_fleet_scope("healthy-fleet"),
            infra_env_scope("b-healthy"),
        ],
        "a verdict clears this head, the capability set that took it, and the machine it ran on"
    );

    let mut pass = observation("obs-b-pass", "commit-test", "executor-environment");
    pass.job_id = Some("job-test".to_string());
    pass.infra_reset_scopes = cleared;
    record_fresh_check_observation(db.clone(), pass).unwrap();

    let claim = claim_check_execution(db, "project-a", "rust", "input-rust", &fleet).unwrap();
    let CheckExecutionClaim::Clear { avoid, .. } = claim else {
        panic!("the check still runs; it is one machine that is broken");
    };
    assert_eq!(
        avoid,
        vec!["machine-a".to_string()],
        "B passing must leave A's counter and its avoidance exactly where they were"
    );
}
#[tokio::test]
async fn every_eligible_environment_suppressed_refuses_the_check() {
    let db = cache_db().await;
    let fleet = machine_scopes(
        "commit-test",
        &[("machine-a", "a-broken"), ("machine-b", "b-broken")],
    );
    drive_domain_to_bound(&db, "rust", "ih-rust", &fleet, &infra_env_scope("a-broken"));
    for _ in 1..=OBSERVED_INFRA_FAILURE_BOUND {
        let claim =
            claim_check_execution(db.clone(), "project-a", "rust", "ih-rust", &fleet).unwrap();
        assert!(matches!(claim, CheckExecutionClaim::Clear { .. }));
        let mut failure = failing_result("project-a", "ih-rust", "rust", Some("infrastructure"));
        failure.environment_fingerprint = infra_env_scope("b-broken");
        store_check_result(db.clone(), failure).unwrap();
    }

    let claim = claim_check_execution(db, "project-a", "rust", "ih-rust", &fleet).unwrap();
    let CheckExecutionClaim::Suppressed(suppressed) = claim else {
        panic!("with no clear machine left there is nowhere to place the check");
    };
    assert_eq!(suppressed.domain, InfraRepairDomain::Environment);
    let named: Vec<Option<String>> = suppressed
        .scopes
        .iter()
        .map(|scope| scope.executor_id.clone())
        .collect();
    assert_eq!(
        named,
        vec![Some("machine-a".to_string()), Some("machine-b".to_string())],
        "the refusal names every machine, because each one is a separate repair"
    );
}
#[tokio::test]
async fn a_fleet_defect_stays_suppressed_across_commits_and_base_advances() {
    let db = cache_db().await;
    let digest = "no-windows-machine";
    for commit in ["commit-1", "commit-2", "commit-3"] {
        assert!(die_against_fleet(
            &db,
            "executor-windows-check",
            "ih-windows",
            commit,
            digest,
            false,
        ));
    }

    for commit in ["commit-a", "commit-b"] {
        let claim = claim_check_execution(
            db.clone(),
            "project-a",
            "executor-windows-check",
            "ih-windows",
            &fleet_scopes(commit, digest),
        )
        .unwrap();
        let CheckExecutionClaim::Suppressed(suppressed) = claim else {
            panic!("{commit} must not re-arm a defect no commit repairs");
        };
        assert_eq!(suppressed.domain, InfraRepairDomain::Fleet);
    }

    assert!(
        matches!(
            claim_check_execution(
                db,
                "project-a",
                "executor-windows-check",
                "ih-windows",
                &fleet_scopes("commit-b", "one-windows-machine"),
            )
            .unwrap(),
            CheckExecutionClaim::Clear { .. }
        ),
        "a changed capability set must hand the check a fresh budget"
    );
}
#[tokio::test]
async fn a_transient_failure_bounds_only_its_own_head() {
    let db = cache_db().await;
    let digest = "healthy-fleet";
    drive_domain_to_bound(
        &db,
        "rust",
        "ih-rust",
        &fleet_scopes("commit-a", digest),
        &infra_suppression_scope("job-test", "commit-a"),
    );

    let claim = claim_check_execution(
        db.clone(),
        "project-a",
        "rust",
        "ih-rust",
        &fleet_scopes("commit-a", digest),
    )
    .unwrap();
    let CheckExecutionClaim::Suppressed(suppressed) = claim else {
        panic!("the head that spent the budget must be refused");
    };
    assert_eq!(suppressed.domain, InfraRepairDomain::Head);

    assert!(
        matches!(
            claim_check_execution(
                db,
                "project-a",
                "rust",
                "ih-rust",
                &fleet_scopes("commit-b", digest),
            )
            .unwrap(),
            CheckExecutionClaim::Clear { .. }
        ),
        "a transient failure leaves the fleet counter at zero, so the next head runs"
    );
}
#[tokio::test]
async fn retries_of_one_commit_count_once_against_the_fleet() {
    let db = cache_db().await;
    let digest = "fedora-blind";
    for attempt in 0..5 {
        assert!(
            die_against_fleet(&db, "workspace-compile", "ih-ws", "commit-a", digest, false),
            "attempt {attempt} of one head is never refused by the fleet counter"
        );
    }
    assert_eq!(
        fleet_streak(&db, "ih-ws", digest).await,
        1,
        "five deaths of one head are one arm cycle"
    );
}
#[tokio::test]
async fn three_commits_dying_against_one_fleet_suppress_it() {
    let db = cache_db().await;
    let digest = "no-windows-machine";
    for (index, commit) in ["commit-a", "commit-b", "commit-c"].iter().enumerate() {
        assert!(die_against_fleet(
            &db,
            "executor-windows-check",
            "ih-windows",
            commit,
            digest,
            false,
        ));
        if index + 1 < OBSERVED_INFRA_FAILURE_BOUND as usize {
            assert!(die_against_fleet(
                &db,
                "executor-windows-check",
                "ih-windows",
                commit,
                digest,
                false,
            ));
        }
        assert_eq!(
            fleet_streak(&db, "ih-windows", digest).await,
            (index + 1) as i64
        );
    }
    let claim = claim_check_execution(
        db,
        "project-a",
        "executor-windows-check",
        "ih-windows",
        &fleet_scopes("commit-d", digest),
    )
    .unwrap();
    let CheckExecutionClaim::Suppressed(suppressed) = claim else {
        panic!("three heads dying against one fleet must suppress the lane");
    };
    assert_eq!(suppressed.domain, InfraRepairDomain::Fleet);
    assert_eq!(suppressed.streak(), OBSERVED_INFRA_FAILURE_BOUND);
}
#[tokio::test]
async fn a_transient_death_inside_its_grace_counts_toward_nothing() {
    let db = cache_db().await;
    let digest = "fedora-blind";
    for commit in ["commit-a", "commit-b", "commit-c", "commit-d"] {
        assert!(die_against_fleet(
            &db,
            "workspace-compile",
            "ih-ws",
            commit,
            digest,
            true,
        ));
    }
    assert_eq!(fleet_streak(&db, "ih-ws", digest).await, 0);
    assert!(get_suppressed_check_result(
        db.clone(),
        "project-a",
        "workspace-compile",
        "ih-ws",
        &fleet_scopes("commit-e", digest),
    )
    .unwrap()
    .is_none());
}
#[test]
fn an_unaddressable_domain_narrows_to_the_head_scope() {
    let head_only = InfraScopes::head_only("job-test", "commit-test");
    let head = infra_suppression_scope("job-test", "commit-test");
    assert_eq!(
        head_only.scope_for(InfraRepairDomain::Fleet, None, None),
        head
    );
    assert_eq!(
        head_only.scope_for(InfraRepairDomain::Environment, Some("machine-a"), None),
        head
    );

    let with_machine = InfraScopes {
        environments: vec![("machine-a".to_string(), infra_env_scope("digest-a"))],
        ..head_only.clone()
    };
    assert_eq!(
        with_machine.scope_for(InfraRepairDomain::Environment, Some("machine-a"), None),
        infra_env_scope("digest-a")
    );
    assert_eq!(
        with_machine.scope_for(InfraRepairDomain::Environment, Some("machine-b"), None),
        head,
        "a machine this scope set does not address is not a counter to charge"
    );
}
#[tokio::test]
async fn consecutive_infrastructure_failures_suppress_the_triple_at_the_bound() {
    let db = cache_db().await;
    for attempt in 1..=OBSERVED_INFRA_FAILURE_BOUND {
        assert!(
            evaluate_infra_failure(&db, "rust", "ih-rust"),
            "attempt {attempt} must still be admitted — stopping early would \
             strip a transient failure of its retries"
        );
        assert_eq!(
            streak_of(&db, "ih-rust", "rust").await,
            attempt,
            "attempt {attempt} must advance the counter by exactly one"
        );
        assert_eq!(
            suppressed(&db, "rust", "ih-rust"),
            attempt >= OBSERVED_INFRA_FAILURE_BOUND,
            "suppression must begin at the bound and not before it"
        );
    }
    assert!(
        !evaluate_infra_failure(&db, "rust", "ih-rust"),
        "the evaluation after the bound must not execute"
    );

    assert!(get_check_result(db.clone(), "project-a", "rust", "ih-rust")
        .unwrap()
        .is_none());
}
#[tokio::test]
async fn a_new_head_rearms_a_head_scoped_suppression() {
    let db = cache_db().await;
    drive_to_bound(&db, "rust", "ih-rust");

    assert!(matches!(
        claim_check_execution(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-after-repair"),
        )
        .unwrap(),
        CheckExecutionClaim::Clear { .. }
    ));
    assert!(
        get_suppressed_check_result(
            db.clone(),
            "project-a",
            "rust",
            "ih-rust",
            &InfraScopes::head_only("job-test", "commit-after-repair"),
        )
        .unwrap()
        .is_none(),
        "the repaired head must never inherit the old head's diagnostic"
    );

    let mut repaired = test_result("project-a", "tree-after-repair", "rust");
    repaired.input_hash = "ih-rust".to_string();
    store_check_result(db.clone(), repaired).unwrap();
    assert!(
        get_check_result(db, "project-a", "rust", "ih-rust")
            .unwrap()
            .is_some(),
        "the admitted lane must be able to replace suppression with a real verdict"
    );
}
