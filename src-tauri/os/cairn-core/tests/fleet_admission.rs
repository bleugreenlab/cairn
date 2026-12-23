use cairn_fleet::runtime::FleetRuntime;

#[test]
fn linking_test_utils_does_not_open_default_admission() {
    let fleet = FleetRuntime::<()>::default();
    assert!(!fleet.drain_projection.lock().unwrap().initialized);
}

#[test]
fn integration_tests_can_explicitly_open_admission() {
    let fleet = FleetRuntime::<()>::default().open_admission_for_test();
    assert!(fleet.drain_projection.lock().unwrap().initialized);
}
