use super::*;

const CLAIMED_FLAT: &str = "cairn://p/cairn/example-noun";
const CLAIMED_THREAD: &str = "cairn://p/cairn/t/example-noun";

#[test]
fn both_rules_equate_the_two_spellings_of_a_thread_home() {
    for tail in [
        "",
        "/latency",
        "/task/probe",
        "/task/a/task/b",
        "/services/watch",
    ] {
        let flat = format!("cairn://p/CAIRN/general{tail}");
        let marked = format!("cairn://p/cairn/t/general{tail}");
        assert_eq!(canonical_home(&flat), marked);
        assert_eq!(canonical_home(&marked), marked);
        assert!(same_home(&flat, &marked) && same_address(&flat, &marked));
        assert!(is_agent_home(&flat) && is_agent_home(&marked), "{tail}");
        let lower = flat.replace("CAIRN", "cairn");
        assert_eq!(home_spellings(&marked), [marked.clone(), lower.clone()]);
        assert_eq!(address_spellings(&lower), [marked, lower]);
    }
    assert!(!same_home(
        "cairn://p/cairn/general",
        "cairn://p/cairn/general/latency"
    ));
}

#[test]
fn a_claimed_noun_is_the_thread_only_where_the_field_holds_a_home() {
    assert!(same_home(CLAIMED_FLAT, CLAIMED_THREAD));
    assert!(is_agent_home(CLAIMED_FLAT));
    assert_eq!(
        home_spellings(CLAIMED_THREAD),
        [CLAIMED_THREAD.to_string(), CLAIMED_FLAT.to_string()]
    );

    assert!(!same_address(CLAIMED_FLAT, CLAIMED_THREAD));
    assert_eq!(address_spellings(CLAIMED_THREAD), [CLAIMED_THREAD; 2]);
    assert_eq!(address_spellings(CLAIMED_FLAT), [CLAIMED_FLAT; 2]);
    assert!(same_address(
        &format!("{CLAIMED_FLAT}/chat"),
        &format!("{CLAIMED_THREAD}/chat")
    ));
}

#[test]
fn frozen_names_and_values_that_are_not_homes_are_never_read_as_threads() {
    for name in crate::thread_name::NAMES_NEVER_FLAT_THREADS {
        let flat = format!("cairn://p/cairn/{name}");
        let marked = format!("cairn://p/cairn/t/{name}");
        assert!(!same_home(&flat, &marked), "{name}");
        assert!(!is_agent_home(&flat), "{name}");
        assert_eq!(home_spellings(&marked), [marked.clone(), marked]);
    }
    for exact in [
        "operator",
        "cairn://settings",
        "cairn://service-principals/6f1b/9c2d",
        "cairn://p/CAIRN/Not_A_Name",
    ] {
        assert_eq!(canonical_home(exact), exact);
        assert_eq!(home_spellings(exact), [exact, exact]);
    }
    assert!(same_home("cairn://p/CAIRN/42", "cairn://p/cairn/42"));
    assert!(is_agent_home("cairn://p/cairn/42/1/builder"));
    assert!(is_agent_home("cairn://p/cairn/services/watch"));
    assert!(!is_agent_home("cairn://p/cairn/general/chat"));
}

#[test]
fn an_address_keeps_its_query_under_the_ordinary_rule() {
    assert!(same_address(
        "cairn://p/CAIRN/general/chat?offset=1",
        "cairn://p/cairn/t/general/chat?offset=1"
    ));
    assert!(!same_address(
        "cairn://p/cairn/t/general/chat?offset=1",
        "cairn://p/cairn/t/general/chat?offset=2"
    ));
}
