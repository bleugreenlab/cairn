use cairn_common::requests::{DeclaredPublish, DeclaredThen, ThenList};
use cairn_core::config::project_settings::{
    parse_project_settings, ApprovedCommandAction, ApprovedCommandParam, ApprovedCommandPublish,
    ApprovedCommandSpec, ApprovedCommandThen, REHEARSE_MAIN,
};
use cairn_core::operator_requests::fenced_command::declared::*;
use std::collections::BTreeMap;
use std::path::Path;

#[test]
fn tiers_resolve_against_the_current_version() {
    let current = ReleaseVersion::parse("1.2.3").unwrap();
    assert_eq!(current.resolve("sm").unwrap().to_string(), "1.2.4");
    assert_eq!(current.resolve("md").unwrap().to_string(), "1.3.0");
    assert_eq!(current.resolve("lg").unwrap().to_string(), "2.0.0");
}

#[test]
fn a_plain_version_must_be_strictly_greater_than_the_current_one() {
    let current = ReleaseVersion::parse("1.2.3").unwrap();
    for newer in ["1.2.4", "1.3.0", "2.1.0", "1.2.10"] {
        assert_eq!(current.resolve(newer).unwrap().to_string(), newer);
    }
    for not_newer in ["1.2.3", "1.2.2", "0.9.0"] {
        assert!(
            current
                .resolve(not_newer)
                .unwrap_err()
                .contains("must be greater"),
            "{not_newer}"
        );
    }
}

#[test]
fn an_existing_version_is_the_current_one_or_older_and_never_a_tier() {
    let current = ReleaseVersion::parse("1.2.3").unwrap();
    for existing in ["1.2.3", "1.2.2", "0.9.0"] {
        assert_eq!(
            current.resolve_existing(existing).unwrap().to_string(),
            existing
        );
    }
    assert!(current
        .resolve_existing("1.2.4")
        .unwrap_err()
        .contains("bump it first"));
    for tier in ["sm", "md", "lg"] {
        assert!(current
            .resolve_existing(tier)
            .unwrap_err()
            .contains("not bumped yet"));
    }
    assert!(current.resolve_existing("v1.2.3").is_err());
}

#[test]
fn only_plain_release_versions_parse() {
    let current = ReleaseVersion(1, 2, 3);
    for bad in [
        "1.2",
        "1.2.3.4",
        "01.2.3",
        "1.2.3-alpha",
        "1.2.4+build",
        "+1.2.4",
        " 1.2.4",
        "v1.2.4",
        "",
        "patch",
    ] {
        assert!(current.resolve(bad).is_err(), "{bad}");
    }
}

#[test]
fn versions_order_numerically_not_lexically() {
    assert!(ReleaseVersion(1, 2, 10) > ReleaseVersion(1, 2, 9));
    assert!(ReleaseVersion(2, 0, 0) > ReleaseVersion(1, 99, 99));
}

#[test]
fn tier_overflow_is_refused_instead_of_wrapping() {
    for (current, tier) in [
        (ReleaseVersion(1, 2, u64::MAX), "sm"),
        (ReleaseVersion(1, u64::MAX, 2), "md"),
        (ReleaseVersion(u64::MAX, 1, 2), "lg"),
    ] {
        assert!(current.resolve(tier).unwrap_err().contains("overflow"));
    }
}

fn cairn_declared(name: &str) -> ApprovedCommandSpec {
    let config = std::fs::read_to_string(
        std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../../.cairn/config.yaml"),
    )
    .unwrap();
    let (settings, _) = parse_project_settings(&config).unwrap();
    settings.approved_commands.unwrap().remove(name).unwrap()
}

fn cairn_bump() -> ApprovedCommandSpec {
    cairn_declared("bump")
}

#[test]
fn cairns_publish_acts_file_for_the_version_a_bump_already_set() {
    for (name, rehearsal) in [("release", false), ("rehearse-release", true)] {
        let spec = cairn_declared(name);
        for version in ["0.14.2", "0.14.1"] {
            let declared = resolve(name, &spec, &asked(version), "c", &at("0.14.2"))
                .unwrap_or_else(|error| panic!("{name} {version}: {error}"))
                .declaration;
            assert_eq!(
                declared.action,
                Some(DeclaredPublish {
                    kind: "desktopRelease".into(),
                    version: version.into(),
                    rehearsal,
                    channel: None,
                    release_version: None,
                }),
                "{name}"
            );
            assert!(declared.consequence.contains(version), "{name}");
        }
        for (version, refusal) in [("0.14.3", "bump it first"), ("sm", "not bumped yet")] {
            let error = resolve(name, &spec, &asked(version), "c", &at("0.14.2")).unwrap_err();
            assert!(error.contains(refusal), "{name} {version}: {error}");
        }
    }
    let error = resolve("bump", &cairn_bump(), &asked("0.14.2"), "c", &at("0.14.2")).unwrap_err();
    assert!(error.contains("must be greater"), "{error}");
}

fn at(version: &str) -> impl Fn(&str, &str) -> Result<String, String> + '_ {
    move |path, key| {
        assert_eq!((path, key), ("package.json", "version"));
        Ok(version.to_string())
    }
}

fn asked(version: &str) -> BTreeMap<String, String> {
    BTreeMap::from([("version".to_string(), version.to_string())])
}

#[test]
fn cairns_bump_expands_to_the_files_only_bumper_against_a_fixture_at_0_13_8() {
    let spec = cairn_bump();
    for (tier, expected) in [
        ("sm", "0.13.9"),
        ("md", "0.14.0"),
        ("lg", "1.0.0"),
        ("0.13.12", "0.13.12"),
    ] {
        let resolved =
            resolve("bump", &spec, &asked(tier), &"a".repeat(40), &at("0.13.8")).unwrap();
        assert_eq!(
            resolved.command,
            format!("bun run bumpver --files-only {expected}")
        );
        let declared = &resolved.declaration;
        assert_eq!(declared.params[0].requested, tier);
        assert_eq!(declared.params[0].resolved, expected);
        assert_eq!(declared.params[0].current.as_ref().unwrap().value, "0.13.8");
        assert!(
            declared.consequence.contains(expected),
            "{}",
            declared.consequence
        );
        assert!(!declared.consequence.contains("{version}"));
        let lands = declared.lands.as_ref().unwrap();
        assert_eq!(lands.message, format!("Bump version to {expected}"));
        assert!(declared
            .then
            .as_ref()
            .is_some_and(|then| then.0.contains(&DeclaredThen::Rebuild)));
        assert_eq!(
            declared.declaration_digest,
            declaration_digest(&spec).unwrap()
        );
    }
    assert_eq!(
        resolve("bump", &spec, &asked("sm"), "c", &at("0.13.8"))
            .unwrap()
            .timeout_ms,
        spec.timeout.unwrap() * 1_000
    );
}

#[test]
fn a_filing_supplies_exactly_the_declared_params_with_values_they_accept() {
    let spec = cairn_bump();
    let commit = "a".repeat(40);
    for (params, refusal) in [
        (BTreeMap::new(), "requires param `version`"),
        (asked(" "), "requires param `version`"),
        (asked("0.13.8"), "must be greater"),
        (asked("0.13.9; rm -rf ~"), "Invalid release version"),
        (
            BTreeMap::from([
                ("version".to_string(), "sm".to_string()),
                ("tag".to_string(), "yes".to_string()),
            ]),
            "declares no param `tag`",
        ),
    ] {
        let error = resolve("bump", &spec, &params, &commit, &at("0.13.8")).unwrap_err();
        assert!(error.contains(refusal), "{error}");
    }
    let unreadable = resolve("bump", &spec, &asked("sm"), &commit, &at("next")).unwrap_err();
    assert!(
        unreadable.contains("current version in package.json"),
        "{unreadable}"
    );

    let mut choice = spec.clone();
    choice.then = None;
    choice.params = BTreeMap::from([(
        "version".to_string(),
        ApprovedCommandParam::Choice {
            values: vec!["beta".into(), "stable".into()],
        },
    )]);
    let none =
        |_: &str, _: &str| -> Result<String, String> { unreachable!("a choice reads nothing") };
    assert_eq!(
        resolve("bump", &choice, &asked("stable"), &commit, &none)
            .unwrap()
            .command,
        "bun run bumpver --files-only stable"
    );
    assert!(resolve("bump", &choice, &asked("nightly"), &commit, &none)
        .unwrap_err()
        .contains("one of [beta, stable]"));
}

#[test]
fn a_lands_act_is_stale_once_the_tip_reads_another_starting_version() {
    let declared = resolve("bump", &cairn_bump(), &asked("sm"), "c", &at("0.13.8"))
        .unwrap()
        .declaration;
    current_unchanged(&declared, &at("0.13.8")).unwrap();
    let stale = current_unchanged(&declared, &at("0.13.9")).unwrap_err();
    assert!(
        stale.contains("stale against main's 0.13.9")
            && stale.contains("no implicit extra bump is authorized"),
        "{stale}"
    );
}

fn publish(version: &str) -> ApprovedCommandPublish {
    ApprovedCommandPublish {
        kind: "desktopRelease".into(),
        version: version.into(),
        rehearsal: false,
        channel: None,
    }
}

#[test]
fn a_then_list_and_an_action_resolve_their_version_from_the_params() {
    let mut spec = cairn_bump();
    spec.then = Some(ThenList(vec![
        ApprovedCommandThen::Rebuild,
        ApprovedCommandThen::Publish(publish("{version}")),
    ]));
    let declared = resolve("bump", &spec, &asked("sm"), "c", &at("0.13.8"))
        .unwrap()
        .declaration;
    assert_eq!(
        declared.then,
        Some(ThenList(vec![
            DeclaredThen::Rebuild,
            DeclaredThen::Publish(DeclaredPublish {
                kind: "desktopRelease".into(),
                version: "0.13.9".into(),
                rehearsal: false,
                channel: None,
                release_version: None,
            }),
        ]))
    );
    let mut rebuild_only = cairn_bump();
    rebuild_only.then = None;
    assert_ne!(
        declared.declaration_digest,
        declaration_digest(&rebuild_only).unwrap()
    );

    let release = ApprovedCommandSpec {
        label: "Publish the release".into(),
        consequence: "Publishes {version}.".into(),
        params: BTreeMap::from([(
            "version".to_string(),
            ApprovedCommandParam::Choice {
                values: vec!["0.14.1".into(), "latest".into()],
            },
        )]),
        command: String::new(),
        executor: None,
        timeout: None,
        lands: None,
        then: None,
        action: Some(ApprovedCommandAction::Publish(publish("{version}"))),
    };
    let none = |_: &str, _: &str| -> Result<String, String> { unreachable!() };
    let resolved = resolve("release", &release, &asked("0.14.1"), "c", &none).unwrap();
    assert_eq!(resolved.command, "");
    assert_eq!(
        resolved.declaration.action,
        Some(DeclaredPublish {
            kind: "desktopRelease".into(),
            version: "0.14.1".into(),
            rehearsal: false,
            channel: None,
            release_version: None,
        })
    );
    let error = resolve("release", &release, &asked("latest"), "c", &none).unwrap_err();
    assert!(error.contains("resolves to `latest`, not X.Y.Z"), "{error}");

    let mut rehearsal = release.clone();
    rehearsal.action = Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
        rehearsal: true,
        ..publish("{version}")
    }));
    let rehearsed = resolve("release", &rehearsal, &asked("0.14.1"), "c", &none).unwrap();
    assert!(rehearsed.declaration.action.unwrap().rehearsal);
    assert_ne!(
        rehearsed.declaration.declaration_digest,
        resolved.declaration.declaration_digest
    );

    let mut main = rehearsal.clone();
    main.params = BTreeMap::new();
    main.consequence = "Rehearses main.".into();
    main.action = Some(ApprovedCommandAction::Publish(ApprovedCommandPublish {
        rehearsal: true,
        ..publish(REHEARSE_MAIN)
    }));
    let action = resolve("rehearse", &main, &BTreeMap::new(), "c", &none)
        .unwrap()
        .declaration
        .action
        .unwrap();
    assert_eq!(action.version, REHEARSE_MAIN);
    assert!(rehearses_main(&action));
    main.action = Some(ApprovedCommandAction::Publish(publish(REHEARSE_MAIN)));
    let error = resolve("rehearse", &main, &BTreeMap::new(), "c", &none).unwrap_err();
    assert!(error.contains("resolves to `main`, not X.Y.Z"), "{error}");
}

fn git(repo: &Path, args: &[&str]) -> String {
    let output = cairn_core::internal::env::git()
        .args(args)
        .current_dir(repo)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
    String::from_utf8_lossy(&output.stdout).trim().to_string()
}

#[test]
fn the_snapshot_version_is_read_at_the_given_commit_not_the_tip() {
    let Some(bin) = cairn_core_base::jj::tests::jj_bin() else {
        return;
    };
    let home = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    let repo = project.path();
    git(repo, &["init", "-q", "-b", "main"]);
    git(repo, &["config", "user.email", "p@e.com"]);
    git(repo, &["config", "user.name", "P"]);
    let commit_version = |version: &str| {
        std::fs::write(
            repo.join("package.json"),
            format!("{{\"name\": \"cairn\", \"version\": \"{version}\"}}\n"),
        )
        .unwrap();
        git(repo, &["add", "-A"]);
        git(repo, &["commit", "-q", "-m", version]);
        git(repo, &["rev-parse", "HEAD"])
    };
    let snapshot = commit_version("0.14.0");
    let tip = commit_version("0.14.1");

    let jj = cairn_core_base::jj::environment(&bin, home.path());
    let store = cairn_core_base::jj::project_store_dir(home.path(), repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, repo).unwrap();

    assert_eq!(manifest_version_at(&store, &snapshot).unwrap(), "0.14.0");
    assert_eq!(manifest_version_at(&store, &tip).unwrap(), "0.14.1");
    let missing = manifest_version_at(&store, &"f".repeat(40)).unwrap_err();
    assert!(missing.contains("package.json"), "{missing}");
}

#[derive(Default)]
struct FakeHistory {
    tags: BTreeMap<String, String>,
    on_default: Vec<String>,
    landed: Vec<(String, String)>,
}

impl ReleaseHistory for FakeHistory {
    fn tag_commit(&self, tag: &str) -> Result<Option<String>, String> {
        Ok(self.tags.get(tag).cloned())
    }
    fn on_default(&self, commit: &str) -> Result<bool, String> {
        Ok(self.on_default.iter().any(|c| c == commit))
    }
    fn landed_with_subject(&self, subject: &str) -> Result<Vec<(String, String)>, String> {
        Ok(self
            .landed
            .iter()
            .filter(|(_, message)| message.contains(subject))
            .cloned()
            .collect())
    }
}

fn bump_commit(commit: &str, version: &str, trailer: bool) -> (String, String) {
    let message = if trailer {
        sealed_message(&bump_subject(version), "abc", "att-1")
    } else {
        format!("{}\n", bump_subject(version))
    };
    (commit.to_string(), message)
}

#[test]
fn a_release_publishes_its_tag_on_main_or_else_the_accepted_bump_and_nothing_else() {
    let tagged = FakeHistory {
        tags: BTreeMap::from([("v0.14.1".into(), "t".repeat(40))]),
        on_default: vec!["t".repeat(40)],
        landed: vec![bump_commit(&"b".repeat(40), "0.14.1", true)],
    };
    assert_eq!(release_commit(&tagged, "0.14.1").unwrap(), "t".repeat(40));

    let off_main = FakeHistory {
        on_default: vec![],
        ..tagged
    };
    let error = release_commit(&off_main, "0.14.1").unwrap_err();
    assert!(error.contains("not on the default branch"), "{error}");

    let bumped = FakeHistory {
        landed: vec![
            bump_commit(&"b".repeat(40), "0.14.1", true),
            bump_commit(&"h".repeat(40), "0.14.1", false),
            (
                "r".repeat(40),
                format!(
                    "Revert \"{}\"\n\nCairn-Request-Act: x\n",
                    bump_subject("0.14.1")
                ),
            ),
        ],
        ..FakeHistory::default()
    };
    assert_eq!(release_commit(&bumped, "0.14.1").unwrap(), "b".repeat(40));

    for (history, version, refusal) in [
        (FakeHistory::default(), "0.14.1", "accept the bump first"),
        (
            FakeHistory {
                landed: vec![bump_commit(&"h".repeat(40), "0.14.1", false)],
                ..FakeHistory::default()
            },
            "0.14.1",
            "accept the bump first",
        ),
        (
            FakeHistory {
                landed: vec![
                    bump_commit(&"b".repeat(40), "0.14.1", true),
                    bump_commit(&"c".repeat(40), "0.14.1", true),
                ],
                ..FakeHistory::default()
            },
            "0.14.1",
            "tag the one to release",
        ),
        (FakeHistory::default(), "v0.14.1", "Invalid release version"),
    ] {
        let error = release_commit(&history, version).unwrap_err();
        assert!(error.contains(refusal), "{version}: {error}");
    }
}

#[test]
fn the_sealed_message_carries_the_act_and_attempt_trailers_on_lines_of_their_own() {
    let message = sealed_message("Bump version to 0.13.9", "abc", "att-1");
    assert_eq!(
        message,
        "Bump version to 0.13.9\n\nCairn-Request-Act: abc\nCairn-Request-Attempt: att-1\n"
    );
}
