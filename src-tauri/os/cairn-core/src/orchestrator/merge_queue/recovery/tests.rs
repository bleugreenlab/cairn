use super::*;

fn test(id: &str) -> FailureIdentity {
    FailureIdentity {
        suite: "rust-tests".into(),
        platform: "linux".into(),
        kind: FailureKind::Test { id: id.into() },
    }
}

fn lane() -> LaneRef {
    LaneRef {
        suite: "rust-tests".into(),
        platform: "linux".into(),
    }
}

fn red(ids: &[&str]) -> Identities {
    ids.iter().map(|id| test(id)).collect()
}

fn member(id: &str, paths: &[&str]) -> RecoveryMember {
    RecoveryMember {
        entry_id: id.into(),
        fix_round: 0,
        incident_ref: None,
        diff: MemberDiff {
            paths: paths.iter().map(|p| p.to_string()).collect(),
            hunks: Vec::new(),
        },
    }
}

fn strict(failures: Identities) -> ExactBaseEvidence {
    ExactBaseEvidence::Strict {
        observation_id: "base-obs".into(),
        failures,
    }
}

fn view(members: Vec<RecoveryMember>, failures: Identities) -> RecoveryView {
    RecoveryView {
        purpose: BatchPurpose::Ordinary,
        base_sha: "base".into(),
        members,
        red: failures,
        incident: RecoveryIncident {
            id: "inc".into(),
            rounds: 0,
            window_started_ms: None,
        },
        children: Vec::new(),
        exact_base: BTreeMap::from([(lane(), strict(Identities::new()))]),
    }
}

fn policy() -> RecoveryPolicy {
    RecoveryPolicy {
        breaker_rounds: 2,
        breaker_window_ms: 1_800_000,
        now_ms: 10_000,
    }
}

fn child(purpose: BatchPurpose, members: &[&str], verdict: ChildVerdict) -> RecoveryChild {
    RecoveryChild {
        batch_id: format!("{}:{}", purpose.as_str(), members.join("+")),
        purpose,
        members: members.iter().map(|m| m.to_string()).collect(),
        verdict,
    }
}

fn probe(members: &[&str], verdict: ChildVerdict) -> RecoveryChild {
    child(BatchPurpose::RecoveryProbe, members, verdict)
}

fn survivor(members: &[&str], verdict: ChildVerdict) -> RecoveryChild {
    child(BatchPurpose::Survivor, members, verdict)
}

fn settlement(actions: &[RecoveryAction]) -> &Settlement {
    actions
        .iter()
        .find_map(|action| match action {
            RecoveryAction::Settle(settlement) => Some(settlement),
            _ => None,
        })
        .unwrap_or_else(|| panic!("no settlement in {actions:?}"))
}

fn ejected(actions: &[RecoveryAction]) -> Vec<(&str, bool)> {
    settlement(actions)
        .ejected
        .iter()
        .map(|e| (e.entry_id.as_str(), e.escalated))
        .collect()
}

fn started(actions: &[RecoveryAction]) -> Vec<String> {
    actions
        .iter()
        .filter_map(|action| match action {
            RecoveryAction::RunProbe { members, .. } => {
                Some(format!("probe {}", members.join("+")))
            }
            RecoveryAction::RunSurvivor { members } => {
                Some(format!("survivor {}", members.join("+")))
            }
            _ => None,
        })
        .collect()
}

fn holds(actions: &[RecoveryAction]) -> bool {
    actions.last() == Some(&RecoveryAction::Hold)
}

fn abc() -> Vec<RecoveryMember> {
    vec![
        member("a", &["src/alpha.rs"]),
        member("b", &["src/beta.rs"]),
        member("c", &["src/gamma.rs"]),
    ]
}

#[test]
fn an_inherited_red_requeues_everyone_behind_the_base_and_blames_no_one() {
    let mut v = view(abc(), red(&["crate::beta::works"]));
    v.exact_base
        .insert(lane(), strict(red(&["crate::beta::works", "other"])));
    let actions = step(&v, &policy());
    let settled = settlement(&actions);
    assert!(settled.ejected.is_empty());
    assert_eq!(
        (settled.wait, settled.wait_base.as_deref()),
        (Some(EntryWait::BaseRed), Some("base"))
    );
    assert!(!actions
        .iter()
        .any(|a| matches!(a, RecoveryAction::SetSuspects(_))));
}

#[test]
fn an_absent_base_is_asked_for_and_held_only_when_it_would_decide() {
    let mut v = view(abc(), red(&["crate::beta::works"]));
    v.exact_base.insert(lane(), ExactBaseEvidence::Absent);
    let actions = step(&v, &policy());
    assert_eq!(
        actions,
        vec![
            RecoveryAction::RequestExactBase { lane: lane() },
            RecoveryAction::Hold
        ]
    );
    // An unusable base cannot clear the red, so attribution proceeds.
    v.exact_base.insert(
        lane(),
        ExactBaseEvidence::Unusable {
            reason: "partial".into(),
        },
    );
    assert!(started(&step(&v, &policy())).contains(&"probe b".to_string()));
}

#[test]
fn a_red_batch_of_one_is_its_own_witness() {
    let v = view(vec![member("a", &["src/alpha.rs"])], red(&["x"]));
    let actions = step(&v, &policy());
    assert_eq!(ejected(&actions), vec![("a", false)]);
    assert!(actions.iter().any(|a| matches!(
        a,
        RecoveryAction::Risk {
            verdict: RiskVerdict::SoloSuite {
                exact_base_verified: true,
                ..
            },
            ..
        }
    )));
}

#[test]
fn one_suspect_runs_its_probe_beside_a_survivor_of_the_rest() {
    let v = view(abc(), red(&["crate::beta::works"]));
    let actions = step(&v, &policy());
    assert_eq!(started(&actions), vec!["probe b", "survivor a+c"]);
    assert!(holds(&actions));
    assert!(matches!(
        &actions[0],
        RecoveryAction::SetSuspects(s) if s.len() == 1 && s[0].entry_id == "b"
    ));
}

#[test]
fn a_suspect_is_ejected_once_the_survivor_landed_and_its_probe_reproduced() {
    let signature = red(&["crate::beta::works"]);
    let mut v = view(abc(), signature.clone());
    v.children = vec![
        probe(&["b"], ChildVerdict::Red(signature.clone())),
        survivor(&["a", "c"], ChildVerdict::Green),
    ];
    assert!(holds(&step(&v, &policy())), "the survivor has not landed");
    v.children[1].verdict = ChildVerdict::Landed;
    assert_eq!(ejected(&step(&v, &policy())), vec![("b", false)]);
}

#[test]
fn a_survivor_red_with_the_same_signature_exonerates_the_suspect() {
    let signature = red(&["crate::beta::works"]);
    let mut v = view(abc(), signature.clone());
    v.children = vec![
        probe(&["b"], ChildVerdict::Pending),
        survivor(&["a", "c"], ChildVerdict::Red(signature)),
    ];
    let actions = step(&v, &policy());
    assert!(actions.contains(&RecoveryAction::SetSuspects(Vec::new())));
    let settled = settlement(&actions);
    assert!(settled.ejected.is_empty());
    assert_eq!(settled.reason, "recovery:survivor_red");
}

#[test]
fn a_fresh_survivor_red_or_a_green_probe_requeues_the_suspect_unblamed() {
    let signature = red(&["crate::beta::works"]);
    let mut v = view(abc(), signature.clone());
    v.children = vec![
        probe(&["b"], ChildVerdict::Pending),
        survivor(&["a", "c"], ChildVerdict::Red(red(&["elsewhere"]))),
    ];
    let actions = step(&v, &policy());
    assert!(!actions.contains(&RecoveryAction::SetSuspects(Vec::new())));
    assert!(settlement(&actions).ejected.is_empty());

    v.children = vec![
        probe(&["b"], ChildVerdict::Green),
        survivor(&["a", "c"], ChildVerdict::Pending),
    ];
    let actions = step(&v, &policy());
    assert_eq!(settlement(&actions).reason, "recovery:no_contrast");
}

fn abcd() -> Vec<RecoveryMember> {
    ["a", "b", "c", "d"]
        .iter()
        .map(|id| member(id, &[&format!("src/{id}_file.rs")]))
        .collect()
}

#[test]
fn an_unattributed_red_bisects_in_check_in_order() {
    let signature = red(&["nowhere::fails"]);
    let mut v = view(abcd(), signature.clone());
    let actions = step(&v, &policy());
    assert_eq!(started(&actions), vec!["probe a+b", "probe c+d"]);
    assert!(holds(&actions));

    // The second half reproduces; its halves are solos.
    v.children = vec![
        probe(&["a", "b"], ChildVerdict::Green),
        probe(&["c", "d"], ChildVerdict::Red(signature.clone())),
    ];
    assert_eq!(started(&step(&v, &policy())), vec!["probe c", "probe d"]);
    v.children.push(probe(&["c"], ChildVerdict::Green));
    v.children.push(probe(&["d"], ChildVerdict::Red(signature)));
    // A culprit isolated to one member settles as a single suspect.
    assert_eq!(started(&step(&v, &policy())), vec!["survivor a+b+c"]);
}

#[test]
fn a_red_pair_of_clean_solos_ejects_the_later_check_in_after_the_rest_land() {
    let signature = red(&["nowhere::fails"]);
    let mut v = view(abcd(), signature.clone());
    v.children = vec![
        probe(&["a", "b"], ChildVerdict::Green),
        probe(&["c", "d"], ChildVerdict::Green),
    ];
    assert_eq!(started(&step(&v, &policy())), vec!["probe a+c"]);
    v.children.push(probe(&["a", "c"], ChildVerdict::Green));
    v.children
        .push(probe(&["a", "d"], ChildVerdict::Red(signature.clone())));
    assert_eq!(started(&step(&v, &policy())), vec!["probe a", "probe d"]);
    v.children.push(probe(&["a"], ChildVerdict::Green));
    v.children.push(probe(&["d"], ChildVerdict::Green));
    assert_eq!(started(&step(&v, &policy())), vec!["survivor a+b+c"]);
    v.children
        .push(survivor(&["a", "b", "c"], ChildVerdict::Landed));
    let actions = step(&v, &policy());
    assert_eq!(ejected(&actions), vec![("d", false)]);
    assert!(actions.contains(&RecoveryAction::Risk {
        entry_id: "d".into(),
        verdict: RiskVerdict::PairwiseCollision {
            partner: "a".into()
        },
    }));
}

#[test]
fn nothing_reproducing_within_the_bound_escalates_and_ejects_no_one() {
    let signature = red(&["nowhere::fails"]);
    let mut v = view(
        vec![member("a", &["src/x.rs"]), member("b", &["src/y.rs"])],
        signature,
    );
    v.children = vec![
        probe(&["a"], ChildVerdict::Green),
        probe(&["b"], ChildVerdict::Green),
        probe(&["a", "b"], ChildVerdict::Green),
    ];
    let actions = step(&v, &policy());
    assert!(actions
        .iter()
        .any(|a| matches!(a, RecoveryAction::Escalate { breaker: false, .. })));
    assert!(settlement(&actions).ejected.is_empty());
}

#[test]
fn several_suspects_are_each_ejected_only_on_their_own_solo_red() {
    let failures = red(&["crate::alpha::works", "crate::beta::works"]);
    let mut v = view(abc(), failures);
    let actions = step(&v, &policy());
    assert_eq!(started(&actions), vec!["probe a", "probe b"]);
    v.children = vec![
        probe(&["a"], ChildVerdict::Red(red(&["crate::alpha::works"]))),
        probe(&["b"], ChildVerdict::Green),
    ];
    assert_eq!(started(&step(&v, &policy())), vec!["survivor b+c"]);
    v.children.push(survivor(&["b", "c"], ChildVerdict::Landed));
    assert_eq!(ejected(&step(&v, &policy())), vec![("a", false)]);
}

#[test]
fn the_breaker_counts_fix_rounds_in_its_window_and_escalates_at_the_bound() {
    let mut fix = member("a", &["src/alpha.rs"]);
    fix.fix_round = 1;
    fix.incident_ref = Some("inc".into());
    let mut v = view(vec![fix], red(&["x"]));
    let actions = step(&v, &policy());
    assert!(actions.contains(&RecoveryAction::CountRound {
        entry_id: "a".into()
    }));
    assert_eq!(ejected(&actions), vec![("a", false)]);

    v.incident.rounds = 1;
    v.incident.window_started_ms = Some(9_000);
    let actions = step(&v, &policy());
    assert_eq!(ejected(&actions), vec![("a", true)]);
    assert!(actions
        .iter()
        .any(|a| matches!(a, RecoveryAction::Escalate { breaker: true, .. })));

    // A round outside the window starts the count again.
    v.incident.window_started_ms = Some(10_000 - 1_800_001);
    assert_eq!(ejected(&step(&v, &policy())), vec![("a", false)]);
}

#[test]
fn a_lost_child_requeues_into_the_infrastructure_wait() {
    let mut v = view(abc(), red(&["crate::beta::works"]));
    v.children = vec![probe(&["b"], ChildVerdict::Infrastructure)];
    let settled = step(&v, &policy());
    let settled = settlement(&settled);
    assert_eq!(settled.wait, Some(EntryWait::Infrastructure));
    assert!(settled.ejected.is_empty());
}

#[test]
fn compile_errors_point_at_the_member_whose_hunk_holds_the_line() {
    let compile = FailureIdentity {
        suite: "rust-tests".into(),
        platform: "linux".into(),
        kind: FailureKind::Compile {
            krate: "core".into(),
            code: Some("E0308".into()),
            primary_span: Some("src/shared.rs:40".into()),
        },
    };
    let mut a = member("a", &["src/shared.rs"]);
    a.diff.hunks = vec![Hunk {
        path: "src/shared.rs".into(),
        start: 1,
        end: 10,
    }];
    let mut b = member("b", &["src/shared.rs"]);
    b.diff.hunks = vec![Hunk {
        path: "src/shared.rs".into(),
        start: 35,
        end: 45,
    }];
    let suspects = attribute(&[a, b], &Identities::from([compile]));
    assert_eq!(
        suspects
            .iter()
            .map(|s| s.entry_id.as_str())
            .collect::<Vec<_>>(),
        ["b"]
    );
}

fn p0(failures: Identities, base: ExactBaseEvidence) -> RecoveryView {
    let mut v = view(vec![member("p0", &["src/fix.rs"])], failures);
    v.purpose = BatchPurpose::MainRedFix;
    v.exact_base = BTreeMap::from([(lane(), base)]);
    v
}

#[test]
fn a_p0_unblock_waits_for_the_exact_base_and_refuses_on_poor_or_new_evidence() {
    let held = step(&p0(red(&["t1"]), ExactBaseEvidence::Absent), &policy());
    assert_eq!(
        held,
        vec![
            RecoveryAction::RequestExactBase { lane: lane() },
            RecoveryAction::Hold
        ]
    );
    let unusable = ExactBaseEvidence::Unusable {
        reason: "partial".into(),
    };
    assert_eq!(
        ejected(&step(&p0(red(&["t1"]), unusable), &policy())),
        vec![("p0", false)]
    );
    let newly_red = step(&p0(red(&["t1", "t9"]), strict(red(&["t1"]))), &policy());
    assert_eq!(ejected(&newly_red), vec![("p0", false)]);
    let fixes_nothing = step(&p0(red(&["t1"]), strict(red(&["t1"]))), &policy());
    assert_eq!(ejected(&fixes_nothing), vec![("p0", false)]);
}

#[test]
fn a_p0_unblock_that_removes_a_base_failure_publishes_with_its_inherited_reds() {
    let actions = step(&p0(red(&["t1"]), strict(red(&["t1", "target"]))), &policy());
    assert!(actions.contains(&RecoveryAction::Publish {
        tolerated: vec![lane()]
    }));
    assert!(!actions
        .iter()
        .any(|a| matches!(a, RecoveryAction::Settle(_))));
}
