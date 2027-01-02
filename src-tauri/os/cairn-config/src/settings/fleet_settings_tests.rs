#[test]
fn host_memory_group_settings_preserve_authority_and_publish_valid_changes_only() {
    let temp = tempfile::TempDir::new().unwrap();
    let dir = temp.path();
    let mut inventory = crate::fleet::FleetConfig::default();
    for id in ["account-a", "account-b"] {
        inventory.remote_executors.insert(
            id.into(),
            serde_json::from_value(serde_json::json!({
                "host": "host.example", "sshUser": id,
                "binaryPath": "/opt/cairn-exec", "cairnHome": "/home/account/.cairn",
                "executorId": id, "deviceId": format!("{id}-device"),
                "displayName": id, "projectIds": []
            }))
            .unwrap(),
        );
    }
    super::set_fleet(dir, &inventory).unwrap();
    let groups = std::collections::BTreeMap::from([(
        "shared-host".into(),
        crate::fleet::HostMemoryGroup {
            member_executor_ids: vec!["account-a".into(), "account-b".into()],
            this_runner_is_admission_authority: true,
        },
    )]);
    let published = std::cell::Cell::new(false);
    super::set_host_memory_groups(dir, groups.clone(), |config| {
        assert_eq!(config.host_memory_groups, groups);
        published.set(true);
    })
    .unwrap();
    assert!(published.get());
    super::set_fleet(dir, &inventory).unwrap();
    assert_eq!(
        super::read_fleet_strict(dir).unwrap().host_memory_groups,
        groups
    );
    let mut removal = inventory.clone();
    removal.remote_executors.remove("account-a");
    assert!(super::set_fleet(dir, &removal).is_err());
    let mut invalid = groups.clone();
    invalid
        .get_mut("shared-host")
        .unwrap()
        .member_executor_ids
        .push("unknown".into());
    assert!(
        super::set_host_memory_groups(dir, invalid, |_| panic!("invalid change adopted")).is_err()
    );
    assert_eq!(
        super::read_fleet_strict(dir).unwrap().host_memory_groups,
        groups
    );
    super::set_host_memory_groups(dir, Default::default(), |_| {}).unwrap();
    let mut forged = inventory;
    forged.host_memory_groups = groups;
    super::set_fleet(dir, &forged).unwrap();
    assert!(super::read_fleet_strict(dir)
        .unwrap()
        .host_memory_groups
        .is_empty());
}

use super::SettingsFile;

#[test]
fn fleet_config_is_config_only_and_round_trips() {
    let yaml = r#"
buildSlots:
  capacityWaitHorizonSeconds: 900
  defaultTimeoutSeconds: 1800
  cpuAdmission:
    entryUtilization: 0.8
    clearUtilization: 0.65
    entryWindowMs: 20000
    clearWindowMs: 10000
"#;
    let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
    let fleet = &file.fleet().unwrap().unwrap();
    assert_eq!(
        fleet
            .resolve_executor_policy("executor-without-override")
            .cpu_admission,
        fleet.cpu_admission
    );
}

#[test]
fn the_retired_acquisition_deadline_does_not_become_a_wait_horizon() {
    let file: SettingsFile = serde_yaml::from_str(
        "buildSlots:\n  acquisitionDeadlineSeconds: 15\n  defaultTimeoutSeconds: 1800\n",
    )
    .unwrap();
    let fleet = &file.fleet().unwrap().unwrap();
    assert_eq!(
        fleet.capacity_wait_horizon_seconds, 600,
        "the retired key names a quantity this field is not, so it supplies nothing"
    );

    let laundered: SettingsFile =
        serde_yaml::from_str("buildSlots:\n  capacityWaitHorizonSeconds: 20\n").unwrap();
    let laundered = laundered.fleet().unwrap().unwrap();
    assert!(
        laundered.validate().is_err(),
        "no new horizon this short can be written"
    );
}

#[test]
fn a_leftover_horizon_is_healed_where_the_config_is_read() {
    use tempfile::TempDir;

    let temp = TempDir::new().unwrap();
    std::fs::write(
        super::get_settings_path(temp.path()),
        "buildSlots:\n  capacityWaitHorizonSeconds: 20\n  defaultTimeoutSeconds: 1800\n",
    )
    .unwrap();
    let loaded = super::load_fleet(temp.path());
    assert_eq!(loaded.capacity_wait_horizon_seconds, 600);
    assert!(
        loaded.validate().is_ok(),
        "what load hands out must be something save would accept"
    );
}

#[test]
fn remote_executor_inventory_round_trips_without_secret_fields() {
    let yaml = r#"
buildSlots:
  remoteExecutors:
    linux-builder:
      host: bglab-ub.local
      sshUser: dev
      binaryPath: /opt/cairn/cairn-exec
      cairnHome: /home/dev/.cairn
      executorId: linux-builder
      deviceId: linux-builder-device
      displayName: Linux builder
      projectIds: [0f25d369-6e5b-4f5d-b590-b7652d895b4e]
      extraSshArgs: [-4]
"#;
    let file: SettingsFile = serde_yaml::from_str(yaml).unwrap();
    let fleet = &file.fleet().unwrap().unwrap();
    fleet.validate().unwrap();

    let serialized = serde_yaml::to_string(&file).unwrap();
    let reparsed: SettingsFile = serde_yaml::from_str(&serialized).unwrap();
    assert_eq!(reparsed.fleet().unwrap(), file.fleet().unwrap());
    let serialized_lower = serialized.to_ascii_lowercase();
    for forbidden in ["token:", "credential:", "grant:", "secret:"] {
        assert!(
            !serialized_lower.contains(forbidden),
            "settings serialized forbidden secret field {forbidden}"
        );
    }
}

#[test]
fn a_settings_file_naming_the_retired_tunnel_port_still_loads_its_fleet() {
    let temp = tempfile::TempDir::new().unwrap();
    let yaml = r#"
buildSlots:
  machineServices:
    axon/axon:
      machines:
        local: {}
  remoteExecutors:
    bglab-ub:
      host: bglab-ub.local
      sshUser: dev
      binaryPath: /home/dev/.local/bin/cairn-exec
      cairnHome: /home/dev/.cairn-exec
      executorId: bglab-ub
      deviceId: bglab-ub-device
      displayName: bglab-ub
      projectIds: []
      tunnelPort: 43849
      extraSshArgs: [-4]
  drainedMachines:
    - bglab-mac
"#;
    std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
    let fleet = super::load_fleet(temp.path());
    let remote = fleet
        .remote_executors
        .get("bglab-ub")
        .expect("enrollment survives");
    assert_eq!(remote.host.as_deref(), Some("bglab-ub.local"));
    assert_eq!(remote.extra_ssh_args, vec!["-4".to_string()]);
    assert_eq!(remote.legacy_tunnel_port, Some(43_849));
    assert!(fleet.is_machine_drained("bglab-mac"));
    assert!(!fleet.machine_services.is_empty());
    let selections = fleet.machine_services.clone();
    super::set_fleet(temp.path(), &fleet).unwrap();
    let serialized = std::fs::read_to_string(super::get_settings_path(temp.path())).unwrap();
    assert!(!serialized.contains("tunnelPort"));
    let reopened = super::load_fleet(temp.path());
    assert!(reopened.remote_executors.contains_key("bglab-ub"));
    assert!(reopened.is_machine_drained("bglab-mac"));
    assert_eq!(reopened.machine_services, selections);
    assert_eq!(
        reopened.remote_executors["bglab-ub"].legacy_tunnel_port,
        None
    );
    std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
    super::mutate_fleet(temp.path(), |_| Ok(()), |_| {}).unwrap();
    assert_eq!(super::load_fleet(temp.path()).machine_services, selections);
    assert_eq!(
        super::load_fleet(temp.path()).remote_executors["bglab-ub"].extra_ssh_args,
        vec!["-4".to_string()]
    );
    std::fs::write(super::get_settings_path(temp.path()), yaml).unwrap();
    assert!(super::migrate_desktop_automation(temp.path())
        .unwrap()
        .is_none());
}

#[test]
fn set_fleet_keeps_the_roles_on_disk_and_mutate_fleet_changes_them() {
    use crate::fleet::{FleetConfig, MachineRole, COLOCATED_EXECUTOR_ID};
    let temp = tempfile::TempDir::new().unwrap();
    let dir = temp.path();

    let stale = super::load_fleet(dir);
    let published = std::cell::RefCell::new(Vec::new());
    super::mutate_fleet(
        dir,
        |fleet| {
            fleet.set_machine_role(COLOCATED_EXECUTOR_ID, MachineRole::InferenceOnly);
            Ok(())
        },
        |fleet| published.borrow_mut().push(fleet.role_executor_ids()),
    )
    .unwrap();
    assert_eq!(
        published.into_inner(),
        vec![vec![(
            COLOCATED_EXECUTOR_ID.to_string(),
            MachineRole::InferenceOnly
        )]],
        "the written roles are published"
    );

    super::set_fleet(dir, &stale).unwrap();
    assert_eq!(
        super::load_fleet(dir).machine_role(COLOCATED_EXECUTOR_ID),
        MachineRole::InferenceOnly,
        "a stale whole-fleet write does not undo the role"
    );

    let mut forged = super::load_fleet(dir);
    forged.set_machine_role(COLOCATED_EXECUTOR_ID, MachineRole::General);
    super::set_fleet(dir, &forged).unwrap();
    assert_eq!(
        super::load_fleet(dir).machine_role(COLOCATED_EXECUTOR_ID),
        MachineRole::InferenceOnly
    );

    std::fs::write(
        super::get_settings_path(dir),
        "buildSlots: [not, a, mapping]\n",
    )
    .unwrap();
    assert!(super::mutate_fleet(dir, |_| Ok(()), |_: &FleetConfig| {}).is_err());
}

#[test]
fn set_fleet_cannot_plant_remove_or_restore_machine_services() {
    use crate::fleet::{FleetConfig, MachineSelection, MachineServiceKey};
    let temp = tempfile::TempDir::new().unwrap();
    let dir = temp.path();
    let key: MachineServiceKey = "axon/axon".parse().unwrap();
    let mut forged = FleetConfig::default();
    forged
        .machine_services
        .select(key.clone(), "local", MachineSelection::default())
        .unwrap();

    super::set_fleet(dir, &forged).unwrap();
    assert!(
        super::load_fleet(dir).machine_services.is_empty(),
        "a snapshot cannot plant a selection"
    );
    super::mutate_fleet(
        dir,
        |fleet| {
            fleet.machine_services = forged.machine_services.clone();
            Ok(())
        },
        |_| {},
    )
    .unwrap();
    super::set_fleet(dir, &FleetConfig::default()).unwrap();
    assert_eq!(
        super::load_fleet(dir).machine_services,
        forged.machine_services,
        "an omitted row cannot remove a selection"
    );
}

#[test]
fn set_fleet_preserves_only_the_disks_legacy_desktop_selection() {
    use crate::fleet::FleetConfig;
    let temp = tempfile::TempDir::new().unwrap();
    let dir = temp.path();
    let legacy = "desktopAutomation:\n  enabled: true\n  machines:\n    local: {}\n";
    let forged: FleetConfig = serde_yaml::from_str(legacy).unwrap();
    super::set_fleet(dir, &forged).unwrap();
    assert!(super::load_fleet(dir).machine_services.is_empty());
    std::fs::write(
        super::get_settings_path(dir),
        format!(
            "buildSlots:\n{}",
            legacy
                .lines()
                .map(|line| format!("  {line}\n"))
                .collect::<String>()
        ),
    )
    .unwrap();
    let expected = super::load_fleet(dir).machine_services;
    assert!(!expected.is_empty());
    super::set_fleet(dir, &FleetConfig::default()).unwrap();
    assert_eq!(super::load_fleet(dir).machine_services, expected);
}

#[test]
fn the_desktop_automation_conversion_is_persisted_once() {
    use crate::fleet::{MachineServiceKey, AXON_MACHINE_SERVICE};
    let temp = tempfile::TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(
            super::get_settings_path(dir),
            "voice:\n  enabled: false\nbuildSlots:\n  desktopAutomation:\n    enabled: true\n    machines:\n      local:\n        binary: /Applications/Axon.app/Contents/Resources/bin/axon\n      bgsrv-mac:\n        enabled: true\n",
        )
        .unwrap();
    let key: MachineServiceKey = AXON_MACHINE_SERVICE.parse().unwrap();
    assert_eq!(
        super::load_fleet(dir)
            .machine_services
            .machines_for(&key)
            .len(),
        2,
        "a read before the conversion is written already sees it"
    );
    super::migrate_desktop_automation(dir).unwrap().unwrap();
    let written = std::fs::read_to_string(super::get_settings_path(dir)).unwrap();
    assert!(!written.contains("desktopAutomation"), "{written}");
    assert!(written.contains("machineServices"), "{written}");
    assert!(written.contains("voice:"), "unrelated settings survive");
    assert!(super::migrate_desktop_automation(dir).unwrap().is_none());
    assert_eq!(
        std::fs::read_to_string(super::get_settings_path(dir)).unwrap(),
        written,
        "a second run writes nothing"
    );
    let fleet = super::load_fleet(dir);
    assert_eq!(
        fleet
            .machine_services
            .selection(&key, "local")
            .and_then(crate::fleet::MachineSelection::override_command),
        Some("/Applications/Axon.app/Contents/Resources/bin/axon")
    );
    assert!(fleet
        .machine_services
        .selection(&key, "bgsrv-mac")
        .is_some());
}

#[test]
fn set_fleet_preserves_unrelated_settings_and_reopens() {
    use crate::fleet::FleetConfig;
    use tempfile::TempDir;

    let temp = TempDir::new().unwrap();
    let dir = temp.path();
    std::fs::write(super::get_settings_path(dir), "logLevel: standard\n").unwrap();
    let config = FleetConfig {
        executor_listener: Some(crate::fleet::ExecutorListenerSettings {
            bind: "0.0.0.0:3850".into(),
            advertised_endpoints: vec!["runner.tailnet:3850".into()],
        }),
        capacity_wait_horizon_seconds: 120,
        default_timeout_seconds: 900,
        cpu_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
            entry: 0.82,
            clear: 0.68,
            entry_window_ms: 20_000,
            clear_window_ms: 10_000,
        },
        memory_admission: cairn_common::executor_protocol::StallInstrumentPolicy {
            entry: 0.15,
            clear: 0.03,
            entry_window_ms: 10_000,
            clear_window_ms: 30_000,
        },
        ..FleetConfig::default()
    };

    super::set_fleet(dir, &config).unwrap();

    assert_eq!(super::load_fleet(dir), config);
    let yaml = std::fs::read_to_string(super::get_settings_path(dir)).unwrap();
    assert!(yaml.contains("logLevel: standard"));
}

#[test]
fn invalid_active_profile_heals_on_load_but_is_rejected_on_save() {
    use crate::fleet::{FleetConfig, DEFAULT_PLACEMENT_PROFILE};
    use tempfile::TempDir;

    let temp = TempDir::new().unwrap();
    std::fs::write(
        super::get_settings_path(temp.path()),
        "buildSlots:\n  activePlacementProfile: vanished\n",
    )
    .unwrap();
    assert_eq!(
        super::load_fleet(temp.path()).active_placement_profile,
        DEFAULT_PLACEMENT_PROFILE
    );

    let invalid = FleetConfig {
        active_placement_profile: "vanished".into(),
        ..FleetConfig::default()
    };
    assert!(super::set_fleet(temp.path(), &invalid).is_err());
}

#[test]
fn built_in_profiles_cannot_be_shadowed_or_deleted() {
    use crate::fleet::{built_in_placement_profiles, FleetConfig, DEFAULT_PLACEMENT_PROFILE};

    let mut fleet = FleetConfig::default();
    let profile = built_in_placement_profiles()[DEFAULT_PLACEMENT_PROFILE].clone();
    assert!(fleet
        .save_placement_profile(DEFAULT_PLACEMENT_PROFILE.into(), profile)
        .is_err());
    assert!(fleet
        .delete_placement_profile(DEFAULT_PLACEMENT_PROFILE)
        .is_err());
}

#[test]
fn fleet_validation_rejects_an_invalid_workspace_cpu_fallback() {
    let mut fleet = crate::fleet::FleetConfig::default();
    fleet.cpu_admission.clear = fleet.cpu_admission.entry;
    assert!(fleet.validate().is_err());
    let mut fleet = crate::fleet::FleetConfig::default();
    fleet.memory_admission.clear = fleet.memory_admission.entry;
    assert!(fleet.validate().is_err());
}
