use super::*;

fn named(name: &str) -> ExecutorSelector {
    ExecutorSelector {
        name: Some(name.to_string()),
        ..ExecutorSelector::default()
    }
}

fn home(satisfies: Option<bool>, live: &[&str]) -> ResidentHome {
    ResidentHome {
        executor_name: "bginf-halo".to_string(),
        satisfies_selector: satisfies,
        fence_gap: None,
        live: live.iter().map(ToString::to_string).collect(),
    }
}

#[test]
fn no_selector_joins_the_environment() {
    assert_eq!(
        decide_resident_placement(
            "terminal `lab`",
            None,
            Some(&home(Some(false), &["REPL `py`"]))
        ),
        ResidentPlacement::Acquire
    );
}

#[test]
fn a_selector_acquires_when_absent_or_satisfied() {
    let selector = named("bgsrv-mac");
    assert_eq!(
        decide_resident_placement("terminal `lab`", Some(&selector), None),
        ResidentPlacement::Acquire
    );
    assert_eq!(
        decide_resident_placement(
            "terminal `lab`",
            Some(&selector),
            Some(&home(Some(true), &[]))
        ),
        ResidentPlacement::Acquire
    );
}

fn unfenceable(satisfies: Option<bool>, live: &[&str]) -> ResidentHome {
    ResidentHome {
        fence_gap: Some("it is linux/aarch64 and its kernel has no Landlock".into()),
        ..home(satisfies, live)
    }
}

#[test]
fn an_idle_home_that_cannot_fence_is_left_for_one_that_can() {
    assert_eq!(
        decide_resident_placement("terminal `lab`", None, Some(&unfenceable(None, &[]))),
        ResidentPlacement::Rehome {
            from: "bginf-halo".to_string()
        }
    );
}

#[test]
fn a_held_home_that_cannot_fence_refuses_naming_it() {
    let ResidentPlacement::Refuse(refusal) = decide_resident_placement(
        "REPL `py`",
        None,
        Some(&unfenceable(None, &["terminal `dev`"])),
    ) else {
        panic!("a held home that cannot fence refuses");
    };
    for expected in ["bginf-halo", "terminal `dev`", "linux/aarch64", "Landlock"] {
        assert!(refusal.contains(expected), "{expected}: {refusal}");
    }
}

#[test]
fn naming_the_home_that_cannot_fence_refuses_without_releasing_it() {
    let ResidentPlacement::Refuse(refusal) = decide_resident_placement(
        "terminal `lab`",
        Some(&named("bginf-halo")),
        Some(&unfenceable(Some(true), &[])),
    ) else {
        panic!("the named machine cannot fence");
    };
    assert!(refusal.contains("Landlock"), "{refusal}");
}

#[test]
fn an_unanswerable_home_is_not_a_mismatch() {
    assert_eq!(
        decide_resident_placement(
            "terminal `lab`",
            Some(&named("bgsrv-mac")),
            Some(&home(None, &["REPL `py`"]))
        ),
        ResidentPlacement::Acquire
    );
}

#[test]
fn an_idle_environment_on_the_wrong_machine_is_re_homed() {
    assert_eq!(
        decide_resident_placement(
            "terminal `lab`",
            Some(&named("bgsrv-mac")),
            Some(&home(Some(false), &[]))
        ),
        ResidentPlacement::Rehome {
            from: "bginf-halo".to_string()
        }
    );
}

#[test]
fn a_live_process_on_the_wrong_machine_refuses_naming_it() {
    let ResidentPlacement::Refuse(refusal) = decide_resident_placement(
        "REPL `py`",
        Some(&named("bgsrv-mac")),
        Some(&home(Some(false), &["terminal `dev`"])),
    ) else {
        panic!("a live terminal on the wrong machine refuses");
    };
    assert_eq!(
            refusal,
            "REPL `py` was not started: terminal `dev` holds this job's environment on **bginf-halo**, which does not match **bgsrv-mac**. Stop it first, or create REPL `py` without `executor` to join it on **bginf-halo**. Nothing was started."
        );
}

#[test]
fn an_unreadable_persisted_selector_is_an_error_not_an_unpinned_terminal() {
    assert!(resident_selector_from_row(Some("{\"name\":"))
        .unwrap_err()
        .contains("recorded `executor`"));
}
