use super::*;

#[test]
fn a_pair_is_settled_only_by_what_would_block_it_again() {
    for state in [Blocked::Conflicted, Blocked::Unrelated] {
        assert!(Blocked::settles_its_pair(state.as_str(), true), "{state:?}");
    }
    assert!(
        !Blocked::settles_its_pair(Blocked::Failed.as_str(), false),
        "a failure is attempted again after a restart"
    );
    assert!(Blocked::settles_its_pair(Blocked::Policy.as_str(), false));
    assert!(
        !Blocked::settles_its_pair(Blocked::Policy.as_str(), true),
        "a policy block lifts with the policy"
    );
}

#[test]
fn only_a_readable_disabled_policy_lets_a_sync_land() {
    assert!(policy_lets_sync_land(r#"{"version":1,"state":"disabled"}"#));
    assert!(!policy_lets_sync_land(
        r#"{"version":1,"state":"enabled","approval_enrollment_id":"phone"}"#
    ));
    assert!(!policy_lets_sync_land("not json"));
}
