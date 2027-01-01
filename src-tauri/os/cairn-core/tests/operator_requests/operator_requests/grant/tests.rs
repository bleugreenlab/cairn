use cairn_common::executor_protocol::{ContainmentObservations, SignedInAccount};
use cairn_common::standing_grant::{GrantAct, GrantExecutor, GrantHolder, GrantLifetime, ReachAsk};
use cairn_core::operator_requests::grant::testing::*;
use cairn_core::operator_requests::grant::*;
use serde_json::json;

fn live(account: Result<&str, &str>) -> LiveExecutor {
    LiveExecutor {
        executor_id: "local".into(),
        device_id: "device".into(),
        name: "local".into(),
        containment: Some(ContainmentObservations {
            executor_build_id: "b".into(),
            boot_generation: "g".into(),
            platform: None,
            current_fingerprints: Vec::new(),
            observations: Vec::new(),
            signed_in_accounts: vec![SignedInAccount {
                provider: "github".into(),
                account: account.ok().map(str::to_string),
                unobservable: account.err().map(str::to_string),
            }],
        }),
    }
}

fn executor() -> GrantExecutor {
    GrantExecutor {
        runner_device_id: "runner".into(),
        executor_id: "local".into(),
        device_id: "device".into(),
    }
}

fn github_act(account: &str) -> GrantAct {
    let live = live(Ok(account));
    let reach = resolve_reach(
        &live,
        &executor(),
        ReachAsk::Tool {
            tool: "gh".into(),
            account: None,
        },
    )
    .unwrap();
    GrantAct {
        label: "github".into(),
        project_id: "cairn".into(),
        project_key: "cairn".into(),
        lifetime: GrantLifetime::Always,
        holder: GrantHolder::Project {
            project_id: "cairn".into(),
        },
        machine: "local".into(),
        reach: vec![reach],
        asker_node: "cairn://p/cairn/1/1/builder".into(),
    }
}

#[test]
fn a_claimed_account_that_differs_from_the_observed_login_is_refused() {
    let live = live(Ok("bleugreen"));
    let ask = |account: &str| ReachAsk::Tool {
        tool: "gh".into(),
        account: Some(account.into()),
    };
    let refused = resolve_reach(&live, &executor(), ask("someone")).unwrap_err();
    assert!(
        refused.contains("bleugreen") && refused.contains("someone"),
        "{refused}"
    );
    let reach = resolve_reach(&live, &executor(), ask("bleugreen")).unwrap();
    assert_eq!(reach.account, "bleugreen");
    assert_eq!(reach.widening.lifted_logins, vec!["github".to_string()]);
    assert!(resolve_reach(
        &live,
        &executor(),
        ReachAsk::Tool {
            tool: "aws".into(),
            account: None
        }
    )
    .is_err());
}

#[test]
fn an_unobservable_account_is_refused() {
    let reason =
        "the environment variable GH_TOKEN carries a token that overrides gh's own configuration";
    let overridden = live(Err(reason));
    let refused = resolve_reach(
        &overridden,
        &executor(),
        ReachAsk::Tool {
            tool: "gh".into(),
            account: None,
        },
    )
    .unwrap_err();
    assert!(refused.contains("GH_TOKEN"), "{refused}");
    let mut unmeasured = live(Ok("bleugreen"));
    unmeasured.containment = None;
    assert!(unmeasured.observed_account("github").is_err());
}

#[test]
fn the_signed_resolution_is_what_gets_minted_or_nothing_is() {
    let act = github_act("bleugreen");
    let moved = recheck_against(&act, &live(Ok("other")), "runner").unwrap_err();
    assert!(
        moved.contains("bleugreen") && moved.contains("other"),
        "{moved}"
    );
    assert!(recheck_against(&act, &live(Ok("bleugreen")), "elsewhere").is_err());
    recheck_against(&act, &live(Ok("bleugreen")), "runner").unwrap();

    let (principal, appearance) = cairn_core::operator_requests::create_thread::testing::operator();
    let rows = rows_for(
        &act,
        "attempt",
        &principal,
        &appearance,
        "cairn://requests/7",
        10,
    );
    assert_eq!(rows.len(), 1);
    let (grant, widening) = &rows[0];
    assert_eq!(widening, &act.reach[0].widening);
    assert_eq!(grant.scope.place, act.reach[0].place());
    assert_eq!(
        grant.constraints.widening_fingerprint(),
        Some(act.reach[0].widening.fingerprint().as_str())
    );
    assert_eq!(grant.constraints.holder(), Some(&act.holder));
    assert_eq!(grant.provenance.decision_actor.as_ref(), Some(&principal));
    assert_eq!(
        grant.provenance.node_uri.as_deref(),
        Some(act.asker_node.as_str())
    );
    assert_eq!(grant.principal.run_id, None);
    assert_eq!(grant.principal.actor, None);
}

#[test]
fn a_flat_filing_lifts_into_its_target_and_other_kinds_pass() {
    let mut payload = json!({
        "kind": "grant", "rationale": "flash the board", "label": "sgpd-rig",
        "reach": [{"kind": "host", "account": "dev@bgcar"}]
    });
    lift_filing(&mut payload).unwrap();
    let target = parse_target(payload.get("target")).unwrap();
    assert_eq!(target.label, "sgpd-rig");
    assert_eq!(
        parse_reach(&target.reach[0]).unwrap(),
        ReachAsk::Host {
            account: "dev@bgcar".into()
        }
    );
    let mut other = json!({"kind": "rebuild", "label": "x"});
    lift_filing(&mut other).unwrap();
    assert_eq!(other, json!({"kind": "rebuild", "label": "x"}));
    for later in ["folder", "device", "processes"] {
        assert!(parse_reach(&json!({"kind": later, "path": "/x"}))
            .unwrap_err()
            .contains("not available yet"));
    }
}
