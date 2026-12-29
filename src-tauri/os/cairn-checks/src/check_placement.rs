use cairn_common::executor_protocol::{
    executor_names_match, CheckSelectorSource, ExecutorSelector,
};
use cairn_common::wire_vocabulary::{intersect_platforms, platforms_admit, PlatformSpec};

use cairn_config::project_settings::CheckCommand;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckPlacementOverride {
    selector: ExecutorSelector,
    source: CheckSelectorSource,
}

impl CheckPlacementOverride {
    pub fn new(selector: ExecutorSelector, source: CheckSelectorSource) -> Result<Self, String> {
        let selector = ExecutorSelector {
            os: selector.os.map(|os| os.trim().to_ascii_lowercase()),
            ..selector
        };
        selector.validate_placement_pin()?;
        Ok(Self { selector, source })
    }

    pub fn selector(&self) -> &ExecutorSelector {
        &self.selector
    }

    pub fn source(&self) -> CheckSelectorSource {
        self.source
    }

    fn label(&self) -> String {
        match (&self.selector.name, self.selector.platform_label()) {
            (Some(name), _) => format!("name={name}"),
            (None, Some(platform)) if self.selector.os.is_some() => format!("os={platform}"),
            (None, Some(arch)) => format!("arch={arch}"),
            (None, None) => "none".to_string(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct EffectiveCheckPlacement {
    pub selector: Option<ExecutorSelector>,
    pub verdict_platforms: Vec<String>,
    pub executor_name: Option<String>,
    #[serde(default)]
    pub explicit_name_override: bool,
    pub note: Option<String>,
}

impl EffectiveCheckPlacement {
    pub fn explicit_executor_name(&self) -> Option<&str> {
        self.executor_name
            .as_deref()
            .filter(|_| self.explicit_name_override)
    }
}

pub fn resolve_check_placement(
    check_name: &str,
    check: &CheckCommand,
    request: Option<&CheckPlacementOverride>,
    machine_platform: impl Fn(&str) -> Option<String>,
) -> Result<EffectiveCheckPlacement, String> {
    resolve_check_placement_with_roles(check_name, check, request, machine_platform, |_| false)
}

pub fn resolve_check_placement_with_roles(
    check_name: &str,
    check: &CheckCommand,
    request: Option<&CheckPlacementOverride>,
    machine_platform: impl Fn(&str) -> Option<String>,
    explicit_only: impl FnOnce(&str) -> bool,
) -> Result<EffectiveCheckPlacement, String> {
    let configured_selector = check
        .executor
        .clone()
        .filter(|selector| !selector.is_empty());
    let configured_platforms = crate::check_identity::verdict_platforms(check);
    let configured = EffectiveCheckPlacement {
        selector: configured_selector.clone(),
        verdict_platforms: configured_platforms.clone(),
        executor_name: None,
        explicit_name_override: false,
        note: None,
    };
    let Some(request) = request else {
        return Ok(configured);
    };
    if request.source() == CheckSelectorSource::Inherited
        && request
            .selector()
            .name
            .as_deref()
            .is_some_and(explicit_only)
    {
        return Ok(EffectiveCheckPlacement {
            note: Some(format!(
                "batch pin {} not applied: the machine is explicit only",
                request.label()
            )),
            ..configured
        });
    }
    match narrow(
        check_name,
        configured_selector.unwrap_or_default(),
        configured_platforms,
        &check.cross_targets,
        request.selector(),
        &machine_platform,
    ) {
        Ok(mut effective) => {
            effective.explicit_name_override = request.source() == CheckSelectorSource::Explicit
                && effective.executor_name.is_some();
            Ok(effective)
        }
        Err(conflict) => match request.source() {
            CheckSelectorSource::Explicit => Err(conflict),
            CheckSelectorSource::Inherited => Ok(EffectiveCheckPlacement {
                note: Some(format!(
                    "batch pin {} not applied: {conflict}",
                    request.label()
                )),
                ..configured
            }),
        },
    }
}

pub fn unknown_request_pin(
    pin: &CheckPlacementOverride,
    unknown_name: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let name = pin.selector.name.as_deref()?;
    let reason = unknown_name(name)?;
    let origin = match pin.source {
        CheckSelectorSource::Explicit => "the requested executor",
        CheckSelectorSource::Inherited => "the batch's executor pin",
    };
    Some(format!(
        "{origin} names no enrolled machine. {reason} The suite's configuration is unaffected."
    ))
}

pub fn unknown_applied_request_pin(
    check: &CheckCommand,
    effective: &EffectiveCheckPlacement,
    pin: &CheckPlacementOverride,
    unknown_name: impl Fn(&str) -> Option<String>,
) -> Option<String> {
    let configured_name = check.executor.as_ref().and_then(|s| s.name.as_deref());
    let applied_name = effective.selector.as_ref().and_then(|s| s.name.as_deref());
    if configured_name.is_some() || applied_name.is_none() {
        return None;
    }
    unknown_request_pin(pin, unknown_name)
}

pub fn validate_requested_placement(
    checks: &std::collections::HashMap<String, CheckCommand>,
    suite: &str,
    pin: &CheckPlacementOverride,
    machine_platform: impl Fn(&str) -> Option<String>,
) -> Result<(), String> {
    let Some(check) = checks.get(suite) else {
        return Ok(());
    };
    let Err(mut conflict) = resolve_check_placement(suite, check, Some(pin), &machine_platform)
    else {
        return Ok(());
    };
    let mut alternatives: Vec<_> = checks
        .iter()
        .filter(|(name, candidate)| {
            name.as_str() != suite
                && command_family(&candidate.command) == command_family(&check.command)
                && resolve_check_placement(name, candidate, Some(pin), &machine_platform).is_ok()
        })
        .map(|(name, _)| format!("`{name}`"))
        .collect();
    alternatives.sort();
    if !alternatives.is_empty() {
        conflict.push_str(&format!(
            ". For this selector, request {} instead (same command family, separate verdict)",
            alternatives.join(" or ")
        ));
    }
    Err(format!("Nothing was filed: {conflict}"))
}

fn command_family(mut command: &str) -> &str {
    command = command.trim();
    while let Some((word, rest)) = command.split_once(char::is_whitespace) {
        let Some((key, value)) = word.split_once('=') else {
            break;
        };
        if !key.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
            || !key.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
            || !value
                .chars()
                .all(|c| c.is_ascii_alphanumeric() || "_.-/".contains(c))
            || command.as_bytes()[word.len()] == b'\n'
        {
            break;
        }
        command = rest.trim_start();
    }
    command
}

fn narrow(
    check_name: &str,
    mut selector: ExecutorSelector,
    mut platforms: Vec<String>,
    cross_targets: &[cairn_domain::CrossTarget],
    pin: &ExecutorSelector,
    machine_platform: &dyn Fn(&str) -> Option<String>,
) -> Result<EffectiveCheckPlacement, String> {
    let mut executor_name = None;
    // WHY: a lane that no wanted platform answers natively can still run on a host that cross-builds
    // one of the Linux platforms it counts.
    let narrow_platforms = |platforms: &mut Vec<String>, wanted: &[String]| {
        let native = intersect_platforms(platforms, wanted);
        if native.is_empty() {
            platforms.retain(|platform| {
                cross_targets.iter().any(|target| {
                    wanted.iter().any(|host| {
                        PlatformSpec::of(host)
                            .os
                            .eq_ignore_ascii_case(&target.host_os)
                    }) && PlatformSpec::of(platform)
                        .admits("linux", target.triple.split('-').next())
                })
            });
        } else {
            *platforms = native;
        }
    };
    if let Some(wanted) = pin.platform_label() {
        let wanted = match pin.os {
            Some(_) => format!("os {wanted}"),
            None => format!("arch {wanted}"),
        };
        if let Some(configured) = &selector.name {
            return Err(format!(
                "{check_name} is configured to run on executor {configured}, so a lane on {wanted} cannot run it"
            ));
        }
        for (key, configured, pinned) in [
            ("os", &selector.os, &pin.os),
            ("arch", &selector.arch, &pin.arch),
        ] {
            if let (Some(configured), Some(pinned)) = (configured, pinned) {
                if !configured.eq_ignore_ascii_case(pinned) {
                    return Err(format!(
                        "{check_name} is configured to run on {key} {configured}, so a lane on {wanted} cannot run it"
                    ));
                }
            }
        }
        let original = platforms.clone();
        if platforms.is_empty() {
            platforms = pin.platforms();
        } else {
            narrow_platforms(&mut platforms, &pin.platforms());
        }
        if platforms.is_empty() {
            return Err(format!(
                "{check_name} counts its verdict only from verdictPlatforms [{}], so a lane on {wanted} cannot produce it",
                original.join(", ")
            ));
        }
        selector.os = pin.os.clone().or(selector.os);
        selector.arch = pin.arch.clone().or(selector.arch);
    }
    if let Some(name) = &pin.name {
        if let Some(configured) = &selector.name {
            if !executor_names_match(configured, name) {
                return Err(format!(
                    "{check_name} is configured to run on executor {configured}, so it cannot run on executor {name}"
                ));
            }
        }
        if let Some(configured) = selector.platform_label() {
            let wanted = selector.platforms();
            selector.arch = None;
            let configured_os = selector.os.take();
            if platforms.is_empty() {
                platforms = wanted;
            } else {
                let native = !intersect_platforms(&platforms, &wanted).is_empty();
                narrow_platforms(&mut platforms, &wanted);
                if !native && !platforms.is_empty() {
                    selector.os = configured_os;
                }
                if platforms.is_empty() {
                    return Err(format!(
                        "{check_name} is configured to run on {configured}, which none of its verdictPlatforms counts"
                    ));
                }
            }
        }
        if let Some(machine) = machine_platform(name) {
            let runs = PlatformSpec::of(&machine);
            if !platforms.is_empty() && !platforms_admit(&platforms, runs.os, runs.arch) {
                let original = platforms.clone();
                narrow_platforms(&mut platforms, std::slice::from_ref(&machine));
                if platforms.is_empty() {
                    return Err(format!(
                        "{check_name} counts its verdict only from verdictPlatforms [{}], and executor {name} runs {machine}, so it cannot produce it",
                        original.join(", ")
                    ));
                }
            }
        }
        selector.name = Some(name.clone());
        executor_name = Some(name.clone());
    }
    Ok(EffectiveCheckPlacement {
        selector: (!selector.is_empty()).then_some(selector),
        verdict_platforms: platforms,
        executor_name,
        explicit_name_override: false,
        note: None,
    })
}

#[doc(hidden)]
pub fn unknown_executor_name_warning(
    fleet: &cairn_fleet::Fleet<()>,
    selector: Option<&ExecutorSelector>,
) -> Option<String> {
    let name = selector?.name.as_deref().filter(|name| !name.is_empty())?;
    fleet
        .unknown_executor_name_diagnostic(name)
        .map(configuration_error)
}

pub fn configuration_error(reason: impl std::fmt::Display) -> String {
    format!("Configuration error: {reason}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn check(yaml: &str) -> CheckCommand {
        serde_yaml::from_str(yaml).unwrap()
    }

    #[test]
    fn cross_verdict_pin_keeps_the_host_selector_and_linux_verdict() {
        let check = check("command: bun run check:rust\nverdictPlatforms: [linux]\ncrossTargets:\n  - hostOs: macos\n    triple: aarch64-unknown-linux-gnu\n    sysrootDigest: aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\n");
        let pin = os("macos", CheckSelectorSource::Explicit);
        let resolved = resolve_check_placement("rust-lint", &check, Some(&pin), |_| None).unwrap();
        assert_eq!(resolved.selector.unwrap().os.as_deref(), Some("macos"));
        assert_eq!(resolved.verdict_platforms, ["linux"]);
    }

    fn rust_tests() -> CheckCommand {
        check(
            "command: bun run test:rust\nverdictPlatforms: [linux, macos]\nexecutor:\n  requiresMacosNestedSandboxWrite: true\n",
        )
    }

    fn os(os: &str, source: CheckSelectorSource) -> CheckPlacementOverride {
        CheckPlacementOverride::new(
            ExecutorSelector {
                os: Some(os.into()),
                ..ExecutorSelector::default()
            },
            source,
        )
        .unwrap()
    }

    fn name(name: &str, source: CheckSelectorSource) -> CheckPlacementOverride {
        CheckPlacementOverride::new(
            ExecutorSelector {
                name: Some(name.into()),
                ..ExecutorSelector::default()
            },
            source,
        )
        .unwrap()
    }

    #[test]
    fn an_unknown_request_name_is_refused_by_source_and_an_os_pin_never_is() {
        let unknown =
            |name: &str| (name == "typo").then(|| "Unknown executor.name 'typo'.".to_string());
        let explicit =
            unknown_request_pin(&name("typo", CheckSelectorSource::Explicit), unknown).unwrap();
        assert!(
            explicit.starts_with(
                "the requested executor names no enrolled machine. Unknown executor.name 'typo'."
            ),
            "{explicit}"
        );
        let inherited =
            unknown_request_pin(&name("typo", CheckSelectorSource::Inherited), unknown).unwrap();
        assert!(
            inherited.starts_with("the batch's executor pin"),
            "{inherited}"
        );
        assert_eq!(
            unknown_request_pin(&name("bginf-halo", CheckSelectorSource::Explicit), unknown),
            None
        );
        assert_eq!(
            unknown_request_pin(&os("linux", CheckSelectorSource::Explicit), |_| Some(
                "x".into()
            )),
            None
        );
    }

    #[test]
    fn only_an_applied_request_name_is_the_requests_to_refuse() {
        let unknown = |name: &str| Some(format!("Unknown executor.name '{name}'."));
        let applied = |check: &CheckCommand, pin: &CheckPlacementOverride| {
            let effective = resolve_check_placement("x", check, Some(pin), |_| None).unwrap();
            unknown_applied_request_pin(check, &effective, pin, unknown)
        };
        let open = check("command: x\n");
        let typo = name("typo", CheckSelectorSource::Explicit);
        applied(&open, &typo).unwrap();
        applied(&open, &name("typo", CheckSelectorSource::Inherited)).unwrap();
        let pinned = check("command: x\nexecutor:\n  name: typo\n");
        assert_eq!(applied(&pinned, &typo), None);
        let other = check("command: x\nexecutor:\n  name: bgsrv\n");
        assert_eq!(
            applied(&other, &name("typo", CheckSelectorSource::Inherited)),
            None
        );
    }

    #[test]
    fn no_override_is_the_configured_placement() {
        let effective =
            resolve_check_placement("rust-tests", &rust_tests(), None, |_| None).unwrap();
        assert_eq!(effective.verdict_platforms, vec!["linux", "macos"]);
        assert!(
            effective
                .selector
                .unwrap()
                .requires_macos_nested_sandbox_write
        );
        assert_eq!(effective.executor_name, None);
        assert_eq!(effective.note, None);
    }

    #[test]
    fn an_os_override_narrows_platforms_and_keeps_configured_capabilities() {
        let configured = rust_tests();
        let effective = resolve_check_placement(
            "rust-tests",
            &configured,
            Some(&os("linux", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap();
        assert_eq!(effective.verdict_platforms, vec!["linux"]);
        let selector = effective.selector.unwrap();
        assert_eq!(selector.os.as_deref(), Some("linux"));
        assert!(selector.requires_macos_nested_sandbox_write);
    }

    #[test]
    fn an_os_override_is_case_insensitive() {
        let request = os("Linux", CheckSelectorSource::Explicit);
        assert_eq!(request.selector().os.as_deref(), Some("linux"));
    }

    #[test]
    fn an_explicit_os_outside_the_trusted_set_is_refused_naming_both_sides() {
        resolve_check_placement(
            "rust-tests",
            &rust_tests(),
            Some(&os("windows", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap_err();
    }

    #[test]
    fn an_inherited_conflict_is_dropped_with_a_note() {
        let effective = resolve_check_placement(
            "rust-tests",
            &rust_tests(),
            Some(&os("windows", CheckSelectorSource::Inherited)),
            |_| None,
        )
        .unwrap();
        assert_eq!(effective.verdict_platforms, vec!["linux", "macos"]);
        assert_eq!(effective.selector.unwrap().os, None);
        effective.note.unwrap();
    }

    #[test]
    fn an_inherited_pin_that_agrees_is_applied() {
        let effective = resolve_check_placement(
            "rust-tests",
            &rust_tests(),
            Some(&os("linux", CheckSelectorSource::Inherited)),
            |_| None,
        )
        .unwrap();
        assert_eq!(effective.verdict_platforms, vec!["linux"]);
        assert_eq!(effective.note, None);
    }

    #[test]
    fn an_os_override_against_a_configured_os_must_agree() {
        let pinned =
            check("command: x\nverdictPlatforms: [linux, macos]\nexecutor:\n  os: macos\n");
        resolve_check_placement(
            "x",
            &pinned,
            Some(&os("linux", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap_err();
        let agreed = resolve_check_placement(
            "x",
            &pinned,
            Some(&os("macos", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap();
        assert_eq!(agreed.verdict_platforms, vec!["macos"]);
    }

    #[test]
    fn an_undeclared_trust_set_admits_any_os_as_its_own() {
        let open = check("command: x\nverdictPlatforms: []\n");
        let effective = resolve_check_placement(
            "x",
            &open,
            Some(&os("windows", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap();
        assert_eq!(effective.verdict_platforms, vec!["windows"]);
        assert!(!effective.explicit_name_override);
    }

    #[test]
    fn a_name_override_keeps_the_configured_trust_set() {
        let effective = resolve_check_placement(
            "rust-tests",
            &rust_tests(),
            Some(&name("fedora", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap();
        assert_eq!(effective.verdict_platforms, vec!["linux", "macos"]);
        assert_eq!(effective.executor_name.as_deref(), Some("fedora"));
        assert!(effective.explicit_name_override);
        assert_eq!(effective.selector.unwrap().name.as_deref(), Some("fedora"));

        let configured = check("command: x\nexecutor:\n  name: fedora\n");
        for request in [None, Some(name("fedora", CheckSelectorSource::Inherited))] {
            let effective = resolve_check_placement("x", &configured, request.as_ref(), |_| {
                Some("linux".into())
            })
            .unwrap();
            assert!(!effective.explicit_name_override);
        }
    }

    #[test]
    fn inherited_explicit_only_name_falls_back_to_configured_placement() {
        let configured = check("command: x\nexecutor:\n  os: linux\n");
        let pin = name("burst", CheckSelectorSource::Inherited);
        let mut effective = resolve_check_placement_with_roles(
            "x",
            &configured,
            Some(&pin),
            |_| Some("linux".into()),
            |name| name == "burst",
        )
        .unwrap();
        assert_eq!(
            effective.note.take().as_deref(),
            Some("batch pin name=burst not applied: the machine is explicit only")
        );
        assert_eq!(
            effective,
            resolve_check_placement("x", &configured, None, |_| None).unwrap()
        );
    }

    #[test]
    fn a_name_override_conflicting_with_a_configured_name_is_refused() {
        let named = check("command: x\nexecutor:\n  name: bgsrv\n");
        resolve_check_placement(
            "x",
            &named,
            Some(&name("fedora", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap_err();
    }

    #[test]
    fn a_name_override_moves_a_configured_os_into_the_trust_set() {
        let pinned =
            check("command: x\nverdictPlatforms: [linux, macos]\nexecutor:\n  os: linux\n");
        let effective = resolve_check_placement(
            "x",
            &pinned,
            Some(&name("fedora", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .unwrap();
        let selector = effective.selector.unwrap();
        assert_eq!(selector.os, None);
        assert_eq!(selector.name.as_deref(), Some("fedora"));
        assert_eq!(effective.verdict_platforms, vec!["linux"]);
    }

    #[test]
    fn an_os_override_against_a_configured_name_is_a_conflict() {
        let named =
            check("command: x\nverdictPlatforms: [linux, macos]\nexecutor:\n  name: bgsrv\n");
        assert!(resolve_check_placement(
            "x",
            &named,
            Some(&os("linux", CheckSelectorSource::Explicit)),
            |_| None,
        )
        .is_err());
    }

    #[test]
    fn an_override_may_state_only_name_or_os() {
        for selector in [
            ExecutorSelector {
                required_toolchains: vec!["rust".into()],
                ..ExecutorSelector::default()
            },
            ExecutorSelector {
                os: Some("plan9".into()),
                ..ExecutorSelector::default()
            },
            ExecutorSelector {
                os: Some("linux".into()),
                name: Some("fedora".into()),
                ..ExecutorSelector::default()
            },
        ] {
            assert!(
                CheckPlacementOverride::new(selector.clone(), CheckSelectorSource::Explicit)
                    .is_err(),
                "{selector:?}"
            );
        }
    }

    #[test]
    fn a_request_and_a_check_meet_on_the_architecture_either_names() {
        let qualified = check("command: x\nverdictPlatforms: [linux/x86_64, macos]\n");
        let on = |os: Option<&str>, arch: Option<&str>| {
            CheckPlacementOverride::new(
                ExecutorSelector {
                    os: os.map(str::to_string),
                    arch: arch.map(str::to_string),
                    ..ExecutorSelector::default()
                },
                CheckSelectorSource::Explicit,
            )
            .unwrap()
        };
        let narrowed = |check: &CheckCommand, pin: &CheckPlacementOverride| {
            resolve_check_placement("x", check, Some(pin), |_| None)
                .map(|effective| effective.verdict_platforms)
        };
        let linux = on(Some("linux"), None);
        let x86 = on(Some("linux"), Some("x86_64"));
        let arm = on(Some("linux"), Some("aarch64"));
        assert_eq!(narrowed(&qualified, &linux).unwrap(), ["linux/x86_64"]);
        assert_eq!(narrowed(&qualified, &x86).unwrap(), ["linux/x86_64"]);
        let refusal = narrowed(&qualified, &arm).unwrap_err();
        assert!(refusal.contains("os linux/aarch64"), "{refusal}");
        assert_eq!(narrowed(&rust_tests(), &x86).unwrap(), ["linux/x86_64"]);
        assert_eq!(
            narrowed(&rust_tests(), &on(None, Some("aarch64"))).unwrap(),
            ["linux/aarch64", "macos/aarch64"]
        );
        let selector = resolve_check_placement("x", &qualified, Some(&x86), |_| None)
            .unwrap()
            .selector
            .unwrap();
        assert_eq!(selector.arch.as_deref(), Some("x86_64"));
    }

    #[test]
    fn a_named_machine_of_the_wrong_architecture_is_refused() {
        let qualified = check("command: x\nverdictPlatforms: [linux/x86_64]\n");
        let on = |platform: &'static str| {
            resolve_check_placement(
                "x",
                &qualified,
                Some(&name("sp1", CheckSelectorSource::Explicit)),
                move |_| Some(platform.into()),
            )
        };
        let refusal = on("linux/aarch64").unwrap_err();
        assert!(
            refusal.contains("executor sp1 runs linux/aarch64"),
            "{refusal}"
        );
        assert_eq!(
            on("linux/x86_64").unwrap().verdict_platforms,
            ["linux/x86_64"]
        );
    }

    fn executor_macos_check() -> CheckCommand {
        check(
            "command: cargo check --manifest-path src-tauri/Cargo.toml --locked --all-targets -p cairn-exec -p cairn-common\nexecutor:\n  requiredToolchains:\n  - rust\nverdictPlatforms:\n- macos\n",
        )
    }

    fn fleet(name: &str) -> Option<String> {
        match name {
            "fedora" => Some("linux".into()),
            "bgsrv-mac" => Some("macos".into()),
            _ => None,
        }
    }

    #[test]
    fn an_explicit_name_on_an_untrusted_platform_is_refused() {
        resolve_check_placement(
            "executor-macos-check",
            &executor_macos_check(),
            Some(&name("fedora", CheckSelectorSource::Explicit)),
            fleet,
        )
        .unwrap_err();
    }

    #[test]
    fn an_incompatible_named_machine_points_to_a_suite_that_counts_its_platform() {
        let checks = [
            (
                "rust-lint".into(),
                check("command: bun run check:rust\nverdictPlatforms: [linux]"),
            ),
            (
                "rust-lint-macos".into(),
                check("command: CAIRN_CHECK_RAW=1 bun run check:rust\nverdictPlatforms: [macos]"),
            ),
            (
                "unrelated".into(),
                check("command: bun run test:rust\nverdictPlatforms: [macos]"),
            ),
        ]
        .into_iter()
        .collect();
        let refusal = validate_requested_placement(
            &checks,
            "rust-lint",
            &name("bgsrv-mac", CheckSelectorSource::Explicit),
            fleet,
        )
        .unwrap_err();
        assert!(
            refusal.contains("executor bgsrv-mac runs macos"),
            "{refusal}"
        );
        assert!(refusal.contains("verdictPlatforms [linux]"), "{refusal}");
        assert!(
            refusal.contains("request `rust-lint-macos` instead"),
            "{refusal}"
        );
        assert!(!refusal.contains("unrelated"), "{refusal}");
    }

    #[test]
    fn a_name_on_a_trusted_platform_or_an_unknown_name_is_kept() {
        let trusted = resolve_check_placement(
            "executor-macos-check",
            &executor_macos_check(),
            Some(&name("bgsrv-mac", CheckSelectorSource::Inherited)),
            fleet,
        )
        .unwrap();
        assert_eq!(trusted.executor_name.as_deref(), Some("bgsrv-mac"));
        assert_eq!(trusted.note, None);
        let unknown = resolve_check_placement(
            "executor-macos-check",
            &executor_macos_check(),
            Some(&name("nowhere", CheckSelectorSource::Explicit)),
            fleet,
        )
        .unwrap();
        assert_eq!(unknown.executor_name.as_deref(), Some("nowhere"));
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CheckMachine {
    pub name: String,
    pub os: String,
}

pub fn unmet_placement(
    placement: &EffectiveCheckPlacement,
    executor: Option<&CheckMachine>,
    verdict_platform: Option<&str>,
) -> Option<String> {
    let machine = executor
        .map(|machine| format!(" on {}", machine.name))
        .unwrap_or_default();
    if let Some(platform) = verdict_platform {
        let ran_on = PlatformSpec::of(platform);
        if !placement.verdict_platforms.is_empty()
            && !platforms_admit(&placement.verdict_platforms, ran_on.os, ran_on.arch)
        {
            return Some(format!(
                "this verdict was produced{machine} for {platform}, but this request counts only \
                 verdicts for {}",
                placement.verdict_platforms.join(", ")
            ));
        }
    }
    if let (Some(wanted), Some(machine)) = (placement.executor_name.as_deref(), executor) {
        if !cairn_common::executor_protocol::executor_names_match(&machine.name, wanted) {
            return Some(format!(
                "this verdict was produced on executor {}, but this request named executor \
                 {wanted}",
                machine.name
            ));
        }
    }
    None
}

#[cfg(test)]
mod unmet_placement_tests;

#[derive(Clone, Copy)]
pub enum ObservedOn<'a> {
    Executor(&'a cairn_common::executor_protocol::CellExecutionMeta),
    Claim(&'a cairn_fleet::execution_lifetime::CellPlacement),
    Coordinator,
    Unplaced,
}

impl<'a> ObservedOn<'a> {
    pub fn resolve(
        provenance: Option<&'a cairn_common::executor_protocol::CellExecutionMeta>,
        claim: Option<&'a cairn_fleet::execution_lifetime::CellPlacement>,
        substrate_failed: bool,
    ) -> Self {
        match (provenance, claim) {
            (Some(meta), _) => Self::Executor(meta),
            (None, Some(placement)) => Self::Claim(placement),
            (None, None) if substrate_failed => Self::Unplaced,
            (None, None) => Self::Coordinator,
        }
    }

    pub fn attestation(self) -> Option<&'a cairn_common::executor_protocol::CellExecutionMeta> {
        match self {
            Self::Executor(meta) => Some(meta),
            _ => None,
        }
    }

    pub fn is_coordinator(self) -> bool {
        match self {
            Self::Executor(meta) => meta.executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID,
            Self::Claim(placement) => {
                placement.executor_id == cairn_config::fleet::COLOCATED_EXECUTOR_ID
            }
            Self::Coordinator => true,
            Self::Unplaced => false,
        }
    }

    pub fn executor_id(self) -> Option<String> {
        match self {
            Self::Executor(meta) => Some(meta.executor_id.clone()),
            Self::Claim(placement) => Some(placement.executor_id.clone()),
            Self::Coordinator | Self::Unplaced => None,
        }
    }

    pub fn connection_generation(self) -> Option<i64> {
        match self {
            Self::Executor(meta) => Some(meta.executor_connection_generation as i64),
            Self::Claim(placement) => Some(placement.generation as i64),
            Self::Coordinator | Self::Unplaced => None,
        }
    }

    pub fn verdict_platform(
        self,
        trusted_platforms: &[String],
    ) -> (Option<String>, Option<String>) {
        if let Self::Claim(placement) = self {
            if let Some(target) = &placement.verdict_target {
                return (Some("linux".into()), target.linux_arch().map(str::to_owned));
            }
            if !trusted_platforms.is_empty()
                && !placement.platform.as_ref().is_some_and(|host| {
                    platforms_admit(trusted_platforms, &host.os, Some(&host.arch))
                })
            {
                return (None, None);
            }
        }
        let (os, arch) = match self {
            Self::Executor(meta) => (meta.verdict_platform.clone(), meta.verdict_arch.clone()),
            Self::Claim(placement) => placement.platform.clone().map_or((None, None), |platform| {
                (Some(platform.os), Some(platform.arch))
            }),
            Self::Coordinator | Self::Unplaced => (None, None),
        };
        let here = self
            .is_coordinator()
            .then(cairn_fleet::execution_lifetime::ExecutorPlatform::this_process);
        (
            os.or_else(|| here.as_ref().map(|platform| platform.os.clone())),
            arch.or_else(|| here.map(|platform| platform.arch)),
        )
    }

    pub fn toolchain_fingerprint(self) -> Option<String> {
        self.attestation()
            .and_then(|meta| meta.toolchain_fingerprint.clone())
            .or_else(|| {
                self.is_coordinator()
                    .then(|| cairn_checkenv::toolchain_identity().to_string())
            })
    }
}

use std::collections::BTreeSet;

pub fn merge_executor_selectors(
    selectors: &mut dyn Iterator<Item = &ExecutorSelector>,
) -> Result<Option<ExecutorSelector>, String> {
    fn merge_scalar(
        current: &mut Option<String>,
        incoming: &Option<String>,
        field: &str,
    ) -> Result<(), String> {
        let Some(incoming) = incoming else {
            return Ok(());
        };
        match current {
            Some(current) if current != incoming => Err(format!(
                "conflicting review check executor selector {field}: {current:?} vs {incoming:?}"
            )),
            Some(_) => Ok(()),
            None => {
                *current = Some(incoming.clone());
                Ok(())
            }
        }
    }

    let mut merged = ExecutorSelector::default();
    let mut toolchains = BTreeSet::new();
    for selector in selectors {
        merge_scalar(&mut merged.name, &selector.name, "name")?;
        merge_scalar(&mut merged.os, &selector.os, "os")?;
        merge_scalar(&mut merged.arch, &selector.arch, "arch")?;
        merged.requires_macos_nested_sandbox_write |= selector.requires_macos_nested_sandbox_write;
        if let Some(incoming) = &selector.containment {
            match &mut merged.containment {
                None => merged.containment = Some(incoming.clone()),
                Some(current) => {
                    if current.process_class != incoming.process_class {
                        return Err(format!(
                            "checks batched together require containment evidence for different process classes: {:?} vs {:?}",
                            current.process_class, incoming.process_class
                        ));
                    }
                    for requirement in &incoming.edges {
                        if !current.edges.contains(requirement) {
                            current.edges.push(requirement.clone());
                        }
                    }
                }
            }
        }
        toolchains.extend(selector.required_toolchains.iter().cloned());
    }
    merged.required_toolchains = toolchains.into_iter().collect();
    if merged.name.is_some() && merged.platform_label().is_some() {
        return Err(
            "checks batched together declare conflicting executor selectors: one names a machine and another names a platform"
                .into(),
        );
    }

    Ok((!merged.is_empty()).then_some(merged))
}

pub type BatchAvoidInputs<'a> = (&'a str, &'a [(String, String)], &'a [String]);

pub fn merge_batch_avoid(items: &[BatchAvoidInputs<'_>]) -> Result<Vec<String>, String> {
    let mut eligible: Vec<String> = Vec::new();
    for (_, environments, _) in items {
        for (executor_id, _) in *environments {
            if !eligible.contains(executor_id) {
                eligible.push(executor_id.clone());
            }
        }
    }
    if eligible.is_empty() {
        return Ok(Vec::new());
    }
    let mut avoid: Vec<String> = eligible
        .iter()
        .filter(|id| items.iter().any(|(_, _, avoid)| avoid.contains(id)))
        .cloned()
        .collect();
    if avoid.len() == eligible.len() {
        return Err(format!(
            "no single machine is clear for every check in this batch, and this batch cannot be split: {}",
            items
                .iter()
                .filter(|(_, _, avoid)| !avoid.is_empty())
                .map(|(name, _, avoid)| format!(
                    "{} is infrastructure-suppressed on {}",
                    name,
                    avoid.join(", ")
                ))
                .collect::<Vec<_>>()
                .join("; ")
        ));
    }
    avoid.sort();
    Ok(avoid)
}
