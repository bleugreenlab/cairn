use super::fleet::mutate_fleet_with_sync;
use super::*;
use crate::drain::*;
use crate::models::UpdateSettings;
use cairn_common::identity::PrincipalRef;

fn principal() -> PrincipalRef {
    PrincipalRef::Human {
        issuer: "test".into(),
        subject: "operator".into(),
        organization: None,
    }
}

#[test]
fn legacy_import_is_durable_before_publication_and_only_at_settings_boundary() {
    let dir = tempfile::tempdir().unwrap();
    let yaml = "buildSlots:\n  drainedMachines: [local, remote]\n";
    std::fs::write(get_settings_path(dir.path()), yaml).unwrap();
    let dto: crate::fleet::FleetConfig = serde_yaml::from_str("drainedMachines: [local]").unwrap();
    assert!(!dto.is_machine_drained("colocated"));
    let outcome = load_fleet_authoritative(dir.path(), |fleet| {
        let persisted = std::fs::read_to_string(get_settings_path(dir.path())).unwrap();
        assert!(!persisted.contains("drainedMachines"));
        assert!(persisted.contains("drains:"));
        assert!(fleet.is_machine_drained("colocated"));
        assert!(fleet.is_machine_drained("remote"));
    })
    .unwrap();
    assert!(outcome.durability_warning.is_none());
    let record = &outcome.value.drains.records("colocated")[0];
    assert_eq!(record.provenance, DrainProvenance::LegacyUnknown);
    let before = std::fs::read(get_settings_path(dir.path())).unwrap();
    let reloaded = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
    assert_eq!(reloaded.drains, outcome.value.drains);
    assert_eq!(
        std::fs::read(get_settings_path(dir.path())).unwrap(),
        before
    );
}

#[test]
fn malformed_and_conflicting_new_state_refuses_load_without_publication_or_replacement() {
    let dir = tempfile::tempdir().unwrap();
    let invalid = [
            "buildSlots: [invalid]",
            "buildSlots:\n  drains: null",
            "buildSlots:\n  drains: {version: 2, machines: {}, liftReceipts: {}, removalReceipts: {}}",
            "buildSlots:\n  drains: {version: 1, machines: {}, liftReceipts: {}}",
            "buildSlots:\n  drainedMachines: [local]\n  drains: {version: 1, machines: {}, liftReceipts: {}, removalReceipts: {}}",
            "buildSlots:\n  drainedMachines: [local, local]",
            "buildSlots:\n  drainedMachines: [null]",
            "[not-a-mapping]",
            "buildSlots: [",
        ];
    for yaml in invalid {
        std::fs::write(get_settings_path(dir.path()), yaml).unwrap();
        let error =
            load_fleet_authoritative(dir.path(), |_| panic!("invalid state must not publish"))
                .unwrap_err();
        assert!(!error.is_empty());
        assert_eq!(
            std::fs::read_to_string(get_settings_path(dir.path())).unwrap(),
            yaml
        );
        assert!(set_fleet(dir.path(), &crate::fleet::FleetConfig::default()).is_err());
    }
}

#[test]
fn stale_and_forged_whole_fleet_snapshots_cannot_erase_or_resurrect_owned_state() {
    let dir = tempfile::tempdir().unwrap();
    let stale = crate::fleet::FleetConfig::default();
    mutate_fleet(
        dir.path(),
        |fleet| {
            fleet
                .drains
                .impose_operator("machine", &principal(), "repair", &[], 1)
        },
        |_| {},
    )
    .unwrap();
    let imposed = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
    set_fleet(dir.path(), &stale).unwrap();
    assert_eq!(load_fleet(dir.path()).drains, imposed.drains);
    let frozen = imposed
        .drains
        .prepare_removal_records("machine", &principal(), "device")
        .unwrap();
    mutate_fleet(
        dir.path(),
        |fleet| {
            fleet.drains.apply_removal(RemovalApplication {
                install_id: "install".into(),
                operation_id: "removal".into(),
                provenance: "proof".into(),
                frozen,
            })
        },
        |_| {},
    )
    .unwrap();
    let cleared = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
    set_fleet(dir.path(), &imposed).unwrap();
    assert_eq!(load_fleet(dir.path()).drains, cleared.drains);
    assert_eq!(cleared.drains.machine_revision("machine"), 2);
    assert_eq!(cleared.drains.removal_receipts().len(), 1);
    let mut forged = stale;
    forged
        .drains
        .impose_operator("other", &principal(), "injected", &[], 1)
        .unwrap();
    set_fleet(dir.path(), &forged).unwrap();
    assert_eq!(load_fleet(dir.path()).drains, cleared.drains);
}

#[test]
fn settings_saves_and_desktop_conversion_preserve_owned_authority() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::write(get_settings_path(dir.path()), "buildSlots:\n  drainedMachines: [local]\n  desktopAutomation:\n    enabled: true\n    machines:\n      local: {enabled: true}\n").unwrap();
    save_settings(dir.path(), &load_settings(dir.path())).unwrap();
    let expected = load_fleet_authoritative(dir.path(), |_| {})
        .unwrap()
        .value
        .drains;
    migrate_desktop_automation(dir.path()).unwrap();
    save_settings(dir.path(), &load_settings(dir.path())).unwrap();
    assert_eq!(
        load_fleet_authoritative(dir.path(), |_| {})
            .unwrap()
            .value
            .drains,
        expected
    );
}

#[test]
fn an_undecodable_fleet_block_neither_defaults_nor_erases_general_settings() {
    let dir = tempfile::tempdir().unwrap();
    let path = get_settings_path(dir.path());
    let yaml = "maxConcurrentExecutions: 2\nbuildSlots:\n  futureFleetField: kept\n  drains:\n    version: 99\n    machines: {local: [{owner: future}]}\n    liftReceipts: {}\n    removalReceipts: {}\n";
    std::fs::write(&path, yaml).unwrap();
    let raw_slots = |bytes: &str| {
        serde_yaml::from_str::<serde_yaml::Value>(bytes).unwrap()["buildSlots"].clone()
    };
    let original_slots = raw_slots(yaml);

    assert!(read_fleet_strict(dir.path()).is_err());
    assert!(load_fleet_authoritative(dir.path(), |_| panic!("must not publish")).is_err());
    assert!(mutate_fleet(dir.path(), |_| Ok(()), |_| panic!("must not publish")).is_err());
    assert!(set_fleet(dir.path(), &crate::fleet::FleetConfig::default()).is_err());
    assert_eq!(std::fs::read_to_string(&path).unwrap(), yaml);

    let mut settings = load_settings(dir.path());
    assert_eq!(settings.max_concurrent_executions, 2);

    save_settings(dir.path(), &settings).unwrap();
    let normalized = std::fs::read_to_string(&path).unwrap();
    assert_eq!(raw_slots(&normalized), original_slots);
    save_settings(dir.path(), &load_settings(dir.path())).unwrap();
    assert_eq!(std::fs::read_to_string(&path).unwrap(), normalized);

    settings.log_retention_days = 3;
    save_settings(dir.path(), &settings).unwrap();
    update_settings(
        dir.path(),
        UpdateSettings {
            bug_reports: Some(false),
            ..UpdateSettings::default()
        },
        &Default::default(),
    )
    .unwrap();
    let saved = std::fs::read_to_string(&path).unwrap();
    assert_eq!(raw_slots(&saved), original_slots);
    let reloaded = load_settings(dir.path());
    assert_eq!(reloaded.max_concurrent_executions, 2);
    assert_eq!(reloaded.log_retention_days, 3);
    assert!(!reloaded.bug_reports);
    assert!(read_fleet_strict(dir.path()).is_err());

    std::fs::write(&path, "buildSlots: null\n").unwrap();
    assert!(read_fleet_strict(dir.path()).is_err());
}

#[test]
fn mutation_failure_does_not_change_file_or_publish() {
    let dir = tempfile::tempdir().unwrap();
    load_fleet_authoritative(dir.path(), |_| {}).unwrap();
    let before = std::fs::read(get_settings_path(dir.path())).unwrap();
    let error = mutate_fleet(
        dir.path(),
        |fleet| {
            fleet
                .drains
                .impose_operator("machine", &principal(), "repair", &[], 1)?;
            Err::<(), _>("injected before commit".into())
        },
        |_| panic!("failed mutation must not publish"),
    )
    .unwrap_err();
    assert_eq!(error, "injected before commit");
    assert_eq!(
        std::fs::read(get_settings_path(dir.path())).unwrap(),
        before
    );
}

#[test]
fn atomic_replacement_failure_preserves_owned_drain_and_has_no_receipt_or_publication() {
    let dir = tempfile::tempdir().unwrap();
    mutate_fleet(
        dir.path(),
        |fleet| {
            fleet
                .drains
                .impose_operator("machine", &principal(), "repair", &[], 1)
        },
        |_| {},
    )
    .unwrap();
    let before = read_fleet_strict(dir.path()).unwrap();
    let path = get_settings_path(dir.path());
    let bytes = std::fs::read(&path).unwrap();
    let backup = dir.path().join("settings.backup");
    let application = LiftApplication {
        install_id: "install".into(),
        workspace_id: "workspace".into(),
        authorization_event_id: "event".into(),
        attempt_id: "attempt".into(),
        claim_id: "claim".into(),
        actor: "execution.fleet".into(),
        kind: "lift_drain".into(),
        executor_id: "machine".into(),
        drain_key: "machine".into(),
        accepted_owner: DrainOwner::Operator,
        operator_generation: before.drains.records("machine")[0].generation,
        machine_revision: before.drains.machine_revision("machine"),
        report_id: "lift-drain:attempt".into(),
    };
    let result = mutate_fleet_committed(
        dir.path(),
        |fleet| {
            let receipt = fleet.drains.apply_lift(application.clone())?;
            std::fs::rename(&path, &backup).unwrap();
            // WHY: a directory fails the replace even under root, where a
            // permission fixture would pass.
            std::fs::create_dir(&path).unwrap();
            Ok(receipt)
        },
        |_| panic!("a failed atomic replacement must not publish"),
    );
    std::fs::remove_dir(&path).unwrap();
    std::fs::rename(&backup, &path).unwrap();
    result.unwrap_err();
    assert_eq!(std::fs::read(&path).unwrap(), bytes);
    let unchanged = read_fleet_strict(dir.path()).unwrap();
    assert_eq!(unchanged.drains, before.drains);
    assert!(unchanged.drains.lift_receipts().is_empty());
    assert_eq!(std::fs::read_dir(dir.path()).unwrap().count(), 1);

    let outcome = mutate_fleet_committed(
        dir.path(),
        |fleet| fleet.drains.apply_lift(application),
        |fleet| assert!(!fleet.is_machine_drained("machine")),
    )
    .unwrap();
    assert_eq!(outcome.value.outcome, LiftOutcome::Cleared);
    let committed = read_fleet_strict(dir.path()).unwrap();
    assert_eq!(committed.drains.machine_revision("machine"), 2);
    assert_eq!(committed.drains.lift_receipts().len(), 1);
}

#[test]
fn unreadable_settings_are_errors_not_an_empty_authoritative_fleet() {
    let dir = tempfile::tempdir().unwrap();
    std::fs::create_dir(get_settings_path(dir.path())).unwrap();
    assert!(
        load_fleet_authoritative(dir.path(), |_| panic!("unreadable must not publish")).is_err()
    );
    assert!(load_settings_file(dir.path()).is_err());
}

#[test]
fn post_replacement_sync_error_is_committed_and_published_not_retryable_failure() {
    let dir = tempfile::tempdir().unwrap();
    let mut published = None;
    let outcome = mutate_fleet_with_sync(
        dir.path(),
        |fleet| {
            fleet
                .drains
                .impose_operator("machine", &principal(), "repair", &[], 1)?;
            Ok(17)
        },
        |fleet| {
            published = Some(fleet.clone());
        },
        |_| Err("injected directory sync failure after replacement".into()),
    )
    .unwrap();
    assert_eq!(outcome.value, 17);
    assert!(outcome
        .durability_warning
        .unwrap()
        .contains("after replacement"));
    let persisted = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
    assert_eq!(published.unwrap().drains, persisted.drains);
    assert!(persisted.is_machine_drained("machine"));
}

#[test]
fn concurrent_mutations_publish_every_fresh_revision_in_commit_order() {
    let dir = tempfile::tempdir().unwrap();
    let revisions = std::sync::Mutex::new(Vec::new());
    std::thread::scope(|scope| {
        for n in 0..8 {
            let dir = dir.path();
            let revisions = &revisions;
            scope.spawn(move || {
                mutate_fleet(
                    dir,
                    |fleet| {
                        fleet.drains.impose_thread(
                            "machine",
                            &format!("thread-{n}"),
                            &principal(),
                            "test",
                            &[],
                            n,
                        )
                    },
                    |fleet| {
                        revisions
                            .lock()
                            .unwrap()
                            .push(fleet.drains.machine_revision("machine"))
                    },
                )
                .unwrap();
            });
        }
    });
    assert_eq!(*revisions.lock().unwrap(), (1..=8).collect::<Vec<_>>());
    let fleet = load_fleet_authoritative(dir.path(), |_| {}).unwrap().value;
    assert_eq!(fleet.drains.records("machine").len(), 8);
    assert_eq!(fleet.drains.machine_revision("machine"), 8);
}
