use cairn_core::internal::orchestrator::landing::repair::Examined;

#[test]
fn each_tip_is_examined_once_per_branch() {
    let examined = Examined::default();
    assert!(examined.first_look("p", "main", "a"));
    assert!(!examined.first_look("p", "main", "a"));
    assert!(examined.first_look("p", "release", "a"));
    assert!(examined.first_look("p", "main", "b"));
    assert!(examined.first_look("q", "main", "b"));
}
