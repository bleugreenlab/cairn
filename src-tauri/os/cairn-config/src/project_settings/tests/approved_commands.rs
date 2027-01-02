use super::*;
use std::collections::BTreeMap;

const APPROVED_BUMP: &str = r#"
approvedCommands:
  bump:
    label: Bump Cairn's version
    consequence: >-
      Sets {version} in package.json and lands that one commit.
    params:
      version:
        type: releaseVersion
        current: {path: package.json, jsonKey: version}
    command: bun run bumpver --files-only {version}
    executor: {requiredToolchains: [bun, rust]}
    timeout: 600
    lands:
      paths: [package.json, changelog/**]
      message: "Bump version to {version}"
    then: rebuild
"#;

#[test]
fn approved_commands_parse_and_round_trip() {
    let (settings, _) = parse_project_settings(APPROVED_BUMP).unwrap();
    let commands = settings.approved_commands.as_ref().unwrap();
    assert_eq!(
        commands.get("bump"),
        Some(&ApprovedCommandSpec {
            label: "Bump Cairn's version".into(),
            consequence: "Sets {version} in package.json and lands that one commit.".into(),
            params: BTreeMap::from([(
                "version".to_string(),
                ApprovedCommandParam::ReleaseVersion {
                    current: VersionSource {
                        path: "package.json".into(),
                        json_key: "version".into(),
                    },
                },
            )]),
            command: "bun run bumpver --files-only {version}".into(),
            executor: Some(ApprovedCommandExecutor {
                required_toolchains: vec!["bun".into(), "rust".into()],
            }),
            timeout: Some(600),
            lands: Some(ApprovedCommandLands {
                paths: vec!["package.json".into(), "changelog/**".into()],
                message: "Bump version to {version}".into(),
            }),
            then: Some(ThenList(vec![ApprovedCommandThen::Rebuild])),
            action: None,
        })
    );
    let serialized = serde_yaml::to_string(&settings).unwrap();
    assert!(serialized.contains("approvedCommands:"), "{serialized}");
    let (reparsed, _) = parse_project_settings(&serialized).unwrap();
    assert_eq!(reparsed.approved_commands, settings.approved_commands);
}

#[test]
fn approved_command_placeholders_are_ordered_and_deduplicated() {
    assert_eq!(
        ApprovedCommandSpec::placeholders("{b} then {a}, again {b}"),
        ["b", "a"]
    );
    assert_eq!(ApprovedCommandSpec::placeholders("{a} and {open"), ["a"]);
}

#[test]
fn approved_commands_refuse_bad_declarations_naming_the_command() {
    let cases: &[(&str, &str, &str)] = &[
        (
            "    timeout: 600\n",
            "    timeout: 600\n    retries: 2\n",
            "retries",
        ),
        (
            "    then: rebuild\n",
            "    then: rebuild\n    timeout2: 1\n",
            "timeout2",
        ),
        ("{version}\"", "{versoin}\"", "versoin"),
        (
            "command: bun run bumpver --files-only {version}",
            "command: bun run x {version",
            "never closes",
        ),
        ("    timeout: 600\n", "    timeout: 21601\n", "ceiling"),
        ("    timeout: 600\n", "    timeout: 0\n", "positive"),
        ("[package.json, changelog/**]", "[../outside]", ".."),
        ("[package.json, changelog/**]", "[/etc/passwd]", "absolute"),
        ("[package.json, changelog/**]", "[\"src/[ab\"]", "unclosed"),
        ("{path: package.json,", "{path: /package.json,", "absolute"),
        ("jsonKey: version", "jsonKey: \" \"", "jsonKey"),
    ];
    for (from, to, expected) in cases {
        assert!(APPROVED_BUMP.contains(from), "fixture lacks {from}");
        let yaml = APPROVED_BUMP.replacen(from, to, 1);
        let error = parse_project_settings(&yaml).unwrap_err();
        assert!(error.contains(expected), "{to}: {error}");
    }

    let without_lands = APPROVED_BUMP
        .replacen("    lands:\n      paths: [package.json, changelog/**]\n      message: \"Bump version to {version}\"\n", "", 1);
    let error = parse_project_settings(&without_lands).unwrap_err();
    assert!(error.contains("approvedCommands.bump"), "{error}");
    assert!(error.contains("`then`"), "{error}");

    let bad_name = APPROVED_BUMP.replacen("  bump:", "  Bump_It:", 1);
    let error = parse_project_settings(&bad_name).unwrap_err();
    assert!(error.contains("approvedCommands.Bump_It"), "{error}");

    let choice = APPROVED_BUMP.replacen(
        "        type: releaseVersion\n        current: {path: package.json, jsonKey: version}\n",
        "        type: choice\n        values: [patch, \"minor version\"]\n",
        1,
    );
    let error = parse_project_settings(&choice).unwrap_err();
    assert!(
        error.contains("approvedCommands.bump: params.version"),
        "{error}"
    );
    assert!(error.contains("minor version"), "{error}");

    let empty_choice = APPROVED_BUMP.replacen(
        "        type: releaseVersion\n        current: {path: package.json, jsonKey: version}\n",
        "        type: choice\n        values: []\n",
        1,
    );
    assert!(parse_project_settings(&empty_choice).is_err());

    let good_choice = choice.replacen("\"minor version\"", "minor", 1);
    parse_project_settings(&good_choice).unwrap();
}

const PUBLISH_THEN: &str =
    "    then: [rebuild, {publish: {kind: desktopRelease, version: \"{version}\"}}]\n";

#[test]
fn then_takes_one_value_or_a_list_and_a_single_rebuild_encodes_as_before() {
    let bump = |yaml: &str| {
        parse_project_settings(yaml)
            .unwrap()
            .0
            .approved_commands
            .unwrap()
            .remove("bump")
            .unwrap()
    };
    let single = bump(APPROVED_BUMP);
    let encoded = serde_json::to_value(&single).unwrap();
    assert_eq!(encoded["then"], serde_json::json!("rebuild"));
    assert!(encoded.get("action").is_none(), "{encoded}");

    let listed = bump(&APPROVED_BUMP.replacen("    then: rebuild\n", PUBLISH_THEN, 1));
    assert_eq!(
        listed.then,
        Some(ThenList(vec![
            ApprovedCommandThen::Rebuild,
            ApprovedCommandThen::Publish(ApprovedCommandPublish {
                kind: "desktopRelease".into(),
                version: "{version}".into(),
                rehearsal: false,
                channel: None,
            }),
        ]))
    );
    let serialized = serde_yaml::to_string(&listed).unwrap();
    let reparsed: ApprovedCommandSpec = serde_yaml::from_str(&serialized).unwrap();
    assert_eq!(reparsed, listed);
    assert_eq!(
        bump(&APPROVED_BUMP.replacen("    then: rebuild\n", "    then: [rebuild]\n", 1)).then,
        single.then
    );

    for (then, expected) in [
        ("    then: []\n", "empty list"),
        ("    then: [rebuild, rebuild]\n", "`rebuild` twice"),
        ("    then: deploy\n", "`then` is `rebuild`"),
        (
            "    then: [{publish: {kind: executor, version: \"{version}\"}}]\n",
            "then[0].publish.kind` must be desktopRelease",
        ),
        (
            "    then: [{publish: {kind: desktopRelease, version: \"{tag}\"}}]\n",
            "`{tag}`, which is not a declared param",
        ),
        (
            "    then: [{publish: {kind: desktopRelease, version: \"{version}\"}}, {publish: {kind: desktopRelease, version: \"{version}\"}}]\n",
            "publishes desktopRelease twice",
        ),
    ] {
        let error = parse_project_settings(&APPROVED_BUMP.replacen("    then: rebuild\n", then, 1))
            .unwrap_err();
        assert!(error.contains("approvedCommands.bump"), "{then}: {error}");
        assert!(error.contains(expected), "{then}: {error}");
    }
}

const APPROVED_RELEASE: &str = r#"
approvedCommands:
  release:
    label: Publish Cairn's release
    consequence: Publishes Cairn {version} publicly.
    params:
      version:
        type: choice
        values: ["0.14.1"]
    action: {publish: {kind: desktopRelease, version: "{version}"}}
"#;

#[test]
fn an_action_runs_no_command_and_refuses_what_only_a_command_takes() {
    let (settings, _) = parse_project_settings(APPROVED_RELEASE).unwrap();
    let release = settings
        .approved_commands
        .unwrap()
        .remove("release")
        .unwrap();
    assert_eq!(
        release.action,
        Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
            kind: "desktopRelease".into(),
            version: "{version}".into(),
            rehearsal: false,
            channel: None,
        }))
    );
    assert!(release.command.is_empty());
    let encoded = serde_json::to_value(&release).unwrap();
    assert!(encoded.get("command").is_none());
    assert_eq!(
        encoded["action"],
        serde_json::json!({"publish": {"kind": "desktopRelease", "version": "{version}"}})
    );

    let rehearsal = parse_project_settings(&APPROVED_RELEASE.replacen(
        "version: \"{version}\"",
        "version: \"{version}\", rehearsal: true",
        1,
    ))
    .unwrap()
    .0
    .approved_commands
    .unwrap()
    .remove("release")
    .unwrap();
    let Some(ApprovedCommandAction::Publish(publish)) = &rehearsal.action else {
        panic!("{rehearsal:?}");
    };
    assert!(publish.rehearsal);
    assert_eq!(
        serde_json::to_value(&rehearsal).unwrap()["action"]["publish"]["rehearsal"],
        true
    );

    let with =
        |extra: &str| APPROVED_RELEASE.replacen("    action:", &format!("{extra}    action:"), 1);
    for (yaml, expected) in [
        (with("    command: bun run release\n"), "takes no `command`"),
        (
            with("    lands: {paths: [package.json], message: x}\n"),
            "takes no `lands`",
        ),
        (
            with("    executor: {requiredToolchains: [bun]}\n"),
            "takes no `executor`",
        ),
        (
            with("    command: x\n    executor: {requiredToolchains: [bun]}\n"),
            "takes no `command`, `executor`",
        ),
        (with("    then: rebuild\n"), "`then` follows a landing"),
        (
            APPROVED_RELEASE.replacen("kind: desktopRelease", "kind: toolPin", 1),
            "`action.publish.kind` must be desktopRelease",
        ),
        (
            APPROVED_RELEASE.replacen(
                "    action: {publish: {kind: desktopRelease, version: \"{version}\"}}\n",
                "",
                1,
            ),
            "declare a `command` or an `action`",
        ),
    ] {
        let error = parse_project_settings(&yaml).unwrap_err();
        assert!(
            error.contains("approvedCommands.release"),
            "{yaml}: {error}"
        );
        assert!(error.contains(expected), "{yaml}: {error}");
    }
}

#[test]
fn a_dev_channel_action_publishes_main_and_nothing_else() {
    let dev = APPROVED_RELEASE.replacen("version: \"{version}\"", "channel: dev, version: main", 1);
    let release = parse_project_settings(&dev)
        .unwrap()
        .0
        .approved_commands
        .unwrap()
        .remove("release")
        .unwrap();
    let Some(ApprovedCommandAction::Publish(publish)) = release.action else {
        panic!("a publish action");
    };
    assert_eq!(publish.channel.as_deref(), Some("dev"));
    assert_eq!(publish.version, REHEARSE_MAIN);
    let rehearsal = APPROVED_RELEASE.replacen(
        "version: \"{version}\"",
        "channel: dev, version: main, rehearsal: true",
        1,
    );
    assert!(parse_project_settings(&rehearsal).is_ok());
    for (yaml, expected) in [
        (
            APPROVED_RELEASE.replacen(
                "version: \"{version}\"",
                "channel: dev, version: \"{version}\"",
                1,
            ),
            "must be `main`",
        ),
        (
            APPROVED_RELEASE.replacen(
                "version: \"{version}\"",
                "channel: nightly, version: main",
                1,
            ),
            "must be stable or dev",
        ),
    ] {
        let error = parse_project_settings(&yaml).unwrap_err();
        assert!(error.contains(expected), "{yaml}: {error}");
    }
}

#[test]
fn only_a_rehearsal_action_may_rehearse_main() {
    let main_rehearsal = APPROVED_RELEASE.replacen(
        "version: \"{version}\"",
        "version: main, rehearsal: true",
        1,
    );
    let release = parse_project_settings(&main_rehearsal)
        .unwrap()
        .0
        .approved_commands
        .unwrap()
        .remove("release")
        .unwrap();
    assert_eq!(
        release.action,
        Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
            kind: "desktopRelease".into(),
            version: REHEARSE_MAIN.into(),
            rehearsal: true,
            channel: None,
        }))
    );

    let live_main = APPROVED_RELEASE.replacen("version: \"{version}\"", "version: main", 1);
    let error = parse_project_settings(&live_main).unwrap_err();
    assert!(
        error.contains("`action.publish.version` is `main`")
            && error.contains("requires `rehearsal: true`"),
        "{error}"
    );

    for then in [
        "    then: [{publish: {kind: desktopRelease, version: main, rehearsal: true}}]\n",
        "    then: [{publish: {kind: desktopRelease, version: main}}]\n",
    ] {
        let error = parse_project_settings(&APPROVED_BUMP.replacen("    then: rebuild\n", then, 1))
            .unwrap_err();
        assert!(
            error.contains("`then[0].publish.version` is `main`")
                && error.contains("only a rehearsal `action` takes"),
            "{then}: {error}"
        );
    }
}

#[test]
fn the_repository_config_declares_the_bump_command() {
    let Some(repository) = live_repo_config() else {
        return;
    };
    let (settings, _) = parse_project_settings(&repository).unwrap();
    let bump = settings
        .approved_commands
        .as_ref()
        .and_then(|commands| commands.get("bump"))
        .expect("the repository config declares approvedCommands.bump");
    let release = |rehearsal| ApprovedCommandPublish {
        kind: "desktopRelease".into(),
        version: "{version}".into(),
        rehearsal,
        channel: None,
    };
    let then = &bump.then.as_ref().expect("bump chains its follow-ons").0;
    assert!(then.contains(&ApprovedCommandThen::Rebuild), "{then:?}");
    assert!(
        then.contains(&ApprovedCommandThen::Publish(release(false))),
        "{then:?}"
    );
    assert!(bump.lands.is_some());
    assert!(matches!(
        bump.params.get("version"),
        Some(ApprovedCommandParam::ReleaseVersion { .. })
    ));
    let commands = settings.approved_commands.as_ref().unwrap();
    for (name, rehearsal) in [("release", false), ("rehearse-release", true)] {
        let command = commands
            .get(name)
            .unwrap_or_else(|| panic!("the repository config declares approvedCommands.{name}"));
        assert_eq!(
            command.action,
            Some(ApprovedCommandAction::Publish(release(rehearsal))),
            "{name}"
        );
    }
    let desktop = settings
        .publish
        .as_ref()
        .and_then(|publish| publish.desktop.as_ref())
        .expect("the repository config declares publish.desktop");
    assert_eq!(
        desktop.targets,
        BTreeMap::from([
            ("aarch64-apple-darwin".to_string(), DesktopBuilder::Fleet),
            (
                "x86_64-unknown-linux-gnu".to_string(),
                DesktopBuilder::Fleet
            ),
            (
                "x86_64-pc-windows-msvc".to_string(),
                DesktopBuilder::GithubActions
            ),
        ])
    );
    assert!(desktop.notify.is_some());
}
