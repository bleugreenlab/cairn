use super::*;

fn open_fleet() -> Fleet {
    Arc::new(FleetRuntime::default().open_admission_for_test())
}

#[test]
fn residency_offer_preserves_managed_custody_on_colocated_executor() {
    let local = RepositoryLocator::ColocatedPath {
        project_id: "project".into(),
        repository_id: "repository".into(),
        absolute_path: "/workspace".into(),
    };
    let managed = residency_offer_repository(&local, false);
    assert!(matches!(managed, RepositoryLocator::ManagedObjects { .. }));
    assert_eq!(residency_offer_repository(&managed, true), managed);
    assert_eq!(residency_offer_repository(&local, true), local);
}

#[test]
fn colocated_acquisition_keeps_the_submitted_path_the_placement_rewrote() {
    let original = crate::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let placement = residency_placement_request(&original);
    assert!(matches!(
        placement.repository,
        RepositoryLocator::ManagedObjects { .. }
    ));
    let fleet = open_fleet();
    let acquired = fleet.residency_acquisition_repository(&original.repository, true);
    assert_eq!(acquired, original.repository);
    assert!(matches!(acquired, RepositoryLocator::ColocatedPath { .. }));
    let remote = fleet.residency_acquisition_repository(&original.repository, false);
    assert_eq!(remote, placement.repository);
    assert_eq!(
        fleet.residency_acquisition_repository(&placement.repository, true),
        placement.repository
    );
}

#[test]
fn contained_colocated_executor_acquires_managed_custody() {
    let original = crate::testing::fleet_residency_request(ResidencyHolder::Job {
        job_id: "job".into(),
    });
    let fleet = open_fleet();
    fleet.require_colocated_managed_custody();
    assert_eq!(
        fleet.residency_acquisition_repository(&original.repository, true),
        residency_placement_request(&original).repository
    );
}
