use cairn_core::updates::*;

fn migration(version: &str) -> MigrationRef {
    MigrationRef {
        version: version.into(),
        name: format!("change_{version}"),
    }
}

fn request(version: &str, channel: &str) -> UpdateInstall {
    UpdateInstall {
        payload: "/home/rebuilds/incoming/x.app.tar.gz".into(),
        version: version.into(),
        channel: channel.into(),
        migrations: Some(vec![migration("0674"), migration("0675")]),
        shown_pending: vec![migration("0675")],
    }
}

#[test]
fn only_release_and_dev_versions_on_their_channels_are_installed() {
    assert!(validate_update_install(&request("0.14.1", "stable")).is_ok());
    assert!(validate_update_install(&request("0.14.1-dev.4123", "dev")).is_ok());
    assert!(validate_update_install(&request("0.14.1", "dev")).is_ok());
    for (version, channel) in [
        ("0.14.1-dev.5", "stable"),
        ("0.14.1-rc.1", "dev"),
        ("0.14", "stable"),
        ("0.014.1", "stable"),
        ("0.14.1", "nightly"),
    ] {
        assert!(
            validate_update_install(&request(version, channel)).is_err(),
            "{version} on {channel}"
        );
    }
}

#[test]
fn a_release_orders_after_its_dev_builds_and_before_the_next_ones() {
    let ordered = [
        "0.14.0",
        "0.14.1-dev.5",
        "0.14.1-dev.12",
        "0.14.1",
        "0.14.2-dev.3",
        "0.15.0",
    ];
    let versions: Vec<_> = ordered
        .map(|version| desktop_version(version).unwrap())
        .into();
    assert!(versions.is_sorted_by(|a, b| a < b));
    for refused in ["0.14", "0.14.1.2", "0.014.1", "0.14.1-rc.1", "v0.14.1", ""] {
        assert!(desktop_version(refused).is_none(), "{refused}");
    }
}

#[test]
fn the_prompt_cannot_have_shown_a_migration_the_update_does_not_list() {
    let mut shown_unlisted = request("0.14.1", "stable");
    shown_unlisted.shown_pending.push(migration("0999"));
    assert!(validate_update_install(&shown_unlisted).is_err());
    let mut malformed = request("0.14.1", "stable");
    malformed.migrations = Some(vec![MigrationRef {
        version: "../x".into(),
        name: "n".into(),
    }]);
    assert!(validate_update_install(&malformed).is_err());
    let mut unlisted = request("0.14.1", "stable");
    unlisted.migrations = None;
    assert!(validate_update_install(&unlisted).is_ok());
}
