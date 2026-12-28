use super::*;

fn placement(platforms: &[&str], name: Option<&str>) -> EffectiveCheckPlacement {
    EffectiveCheckPlacement {
        selector: None,
        verdict_platforms: platforms.iter().map(|p| p.to_string()).collect(),
        executor_name: name.map(Into::into),
        explicit_name_override: false,
        note: None,
    }
}

fn fedora() -> CheckMachine {
    CheckMachine {
        name: "fedora".into(),
        os: "linux".into(),
    }
}

#[test]
fn a_linux_verdict_does_not_answer_a_macos_demand() {
    unmet_placement(&placement(&["macos"], None), Some(&fedora()), Some("linux"))
        .expect("a linux verdict must not stand in for a macos demand");
}

#[test]
fn a_verdict_inside_the_demand_or_without_one_is_met() {
    assert_eq!(
        unmet_placement(&placement(&["linux"], None), Some(&fedora()), Some("Linux")),
        None
    );
    assert_eq!(
        unmet_placement(&placement(&[], None), Some(&fedora()), Some("linux")),
        None
    );
    assert_eq!(
        unmet_placement(&placement(&["macos"], None), None, None),
        None,
        "no recorded machine leaves nothing to compare"
    );
}

#[test]
fn an_architecture_demand_is_met_only_by_a_verdict_from_it() {
    let x86 = placement(&["linux/x86_64"], None);
    let from = |platform| unmet_placement(&x86, Some(&fedora()), Some(platform));
    assert_eq!(from("linux/x86_64"), None);
    assert!(from("linux/aarch64").is_some_and(|unmet| unmet.contains("for linux/aarch64")));
    assert!(
        from("linux").is_some(),
        "an unrecorded architecture proves nothing"
    );
    assert_eq!(
        unmet_placement(
            &placement(&["linux"], None),
            Some(&fedora()),
            Some("linux/aarch64")
        ),
        None
    );
}

#[test]
fn a_named_machine_demand_is_met_only_by_that_machine() {
    assert!(unmet_placement(
        &placement(&[], Some("bglab-mac")),
        Some(&fedora()),
        Some("linux")
    )
    .is_some_and(|unmet| unmet.contains("named executor bglab-mac")));
    assert_eq!(
        unmet_placement(
            &placement(&[], Some("fedora")),
            Some(&fedora()),
            Some("linux")
        ),
        None
    );
}

#[test]
fn a_stopped_cross_linux_claim_never_takes_the_mac_hosts_verdict_platform() {
    use cairn_fleet::execution_lifetime::{CellPlacement, ExecutorPlatform};
    let mut placement = CellPlacement {
        executor_id: cairn_config::fleet::COLOCATED_EXECUTOR_ID.into(),
        generation: 4,
        name: "Mac builder".into(),
        platform: Some(ExecutorPlatform {
            os: "macos".into(),
            arch: "aarch64".into(),
        }),
        verdict_target: Some(cairn_common::executor_protocol::VerdictTarget {
            triple: "x86_64-unknown-linux-gnu".into(),
            sysroot_digest: "fixture".into(),
        }),
    };
    assert_eq!(
        ObservedOn::resolve(None, Some(&placement), true).verdict_platform(&["linux".into()]),
        (Some("linux".into()), Some("x86_64".into()))
    );
    placement.verdict_target.as_mut().unwrap().triple = "unknown".into();
    assert_eq!(
        ObservedOn::resolve(None, Some(&placement), true).verdict_platform(&["linux".into()]),
        (Some("linux".into()), None)
    );
    placement.verdict_target = None;
    assert_eq!(
        ObservedOn::resolve(None, Some(&placement), true).verdict_platform(&["linux".into()]),
        (None, None)
    );
}

#[test]
fn review_batch_selectors_union_toolchains_and_reject_scalar_conflicts() {
    let merged = merge_executor_selectors(
        &mut [
            ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            },
            ExecutorSelector {
                os: Some("linux".into()),
                required_toolchains: vec!["bun".into(), "rust".into()],
                ..ExecutorSelector::default()
            },
        ]
        .iter(),
    )
    .unwrap()
    .unwrap();
    assert_eq!(merged.os.as_deref(), Some("linux"));
    assert_eq!(merged.required_toolchains, vec!["bun", "rust"]);

    merge_executor_selectors(
        &mut [
            ExecutorSelector {
                name: Some("bglab-ub".into()),
                ..ExecutorSelector::default()
            },
            ExecutorSelector {
                name: Some("bglab-mac".into()),
                ..ExecutorSelector::default()
            },
        ]
        .iter(),
    )
    .unwrap_err();

    merge_executor_selectors(
        &mut [
            ExecutorSelector {
                name: Some("bglab-ub".into()),
                ..ExecutorSelector::default()
            },
            ExecutorSelector {
                os: Some("linux".into()),
                ..ExecutorSelector::default()
            },
        ]
        .iter(),
    )
    .unwrap_err();
}

#[test]
fn a_batch_with_no_common_machine_refuses_rather_than_placing() {
    let a = ["machine-a".to_string()];
    let b = ["machine-b".to_string()];
    let mut environments = vec![
        ("machine-a".into(), "env-a".into()),
        ("machine-b".into(), "env-b".into()),
    ];
    merge_batch_avoid(&[
        ("check-0", &environments, &a),
        ("check-1", &environments, &b),
    ])
    .expect_err("no machine is clear for both checks");
    environments.push(("machine-c".into(), "env-c".into()));
    assert_eq!(
        merge_batch_avoid(&[
            ("check-0", &environments, &a),
            ("check-1", &environments, &b)
        ])
        .unwrap(),
        vec!["machine-a".to_string(), "machine-b".to_string()]
    );
}
