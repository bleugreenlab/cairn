use std::collections::{BTreeMap, BTreeSet};

use crate::execution::checks::{CompileTarget, CompileTargets};
use crate::execution::inputs::RustCompileProof;

use super::Candidate;

/// Whether a lane certain to compile `proof` builds a target a recorded break
/// failed in. A lane that reruns the recording `command` reaches it whatever
/// the targets. Otherwise a library failure reaches a lane that builds the
/// library, a library-test failure one that builds that test target, and a
/// test, binary or binary-test failure only one that reported it itself.
pub(super) fn reaches(
    targets: &CompileTargets,
    command: Option<&str>,
    proof: &RustCompileProof,
) -> bool {
    if proof.replays.is_some() && proof.replays.as_deref() == command {
        return true;
    }
    targets.iter().any(|(krate, kinds)| {
        proof.all_targets.contains(krate)
            || (kinds.contains(&CompileTarget::Lib) && proof.crates.contains(krate))
            || (kinds.contains(&CompileTarget::LibTest) && proof.lib_tests.contains(krate))
    })
}

/// Changes that make it unsafe to infer that a historical compiler failure
/// still applies. A rename participates on both its old and new sides.
pub(super) fn touches_compile_inputs(
    changes: &[String],
    crate_roots: &BTreeSet<String>,
    diagnostic_files: &BTreeSet<String>,
) -> bool {
    changes.iter().any(|path| {
        diagnostic_files.contains(path)
            || crate_roots.iter().any(|root| path.starts_with(root))
            || path.split('/').any(|component| component == ".cargo")
            || matches!(
                path.as_str(),
                "rust-toolchain"
                    | "rust-toolchain.toml"
                    | "package.json"
                    | "bun.lock"
                    | cairn_config::project_source::CONFIG_REL_PATH
            )
            || path.starts_with("scripts/")
            || path
                .rsplit('/')
                .next()
                .is_some_and(|name| matches!(name, "Cargo.toml" | "Cargo.lock" | "build.rs"))
    })
}

/// Given matching, unchanged failures (one signature), answer which viable
/// platforms they cover. A proof of recovery on a platform overrides
/// extrapolation to it, not the failures on the remaining platforms.
pub(super) fn covered_platforms<'a>(
    failures: &[&'a Candidate],
    passes: &[&Candidate],
    depth: &BTreeMap<&str, usize>,
    viable: &BTreeSet<&'a str>,
    pass_covers: impl Fn(&Candidate, &Candidate) -> bool,
) -> BTreeMap<&'a str, &'a Candidate> {
    covered_platforms_with_recovery(failures, passes, depth, viable, pass_covers, |_, _| false)
}

pub(super) fn covered_platforms_with_recovery<'a>(
    failures: &[&'a Candidate],
    passes: &[&Candidate],
    depth: &BTreeMap<&str, usize>,
    viable: &BTreeSet<&'a str>,
    pass_covers: impl Fn(&Candidate, &Candidate) -> bool,
    additional_recovery: impl Fn(&Candidate, &Candidate) -> bool,
) -> BTreeMap<&'a str, &'a Candidate> {
    let newer_pass = |platform: &str, failure: &Candidate| {
        let Some(failure_depth) = depth.get(failure.commit.as_str()) else {
            return false;
        };
        passes.iter().any(|pass| {
            pass.platform == platform
                && (depth
                    .get(pass.commit.as_str())
                    .is_some_and(|d| d < failure_depth)
                    || additional_recovery(pass, failure))
                && pass_covers(pass, failure)
        })
    };
    let mut unsuperseded = BTreeMap::<&str, &Candidate>::new();
    for &failure in failures {
        let Some(failure_depth) = depth.get(failure.commit.as_str()) else {
            continue;
        };
        if newer_pass(failure.platform, failure) {
            continue;
        }
        let replace = unsuperseded.get(failure.platform).is_none_or(|old| {
            (failure_depth, std::cmp::Reverse(failure.ran_at))
                < (&depth[old.commit.as_str()], std::cmp::Reverse(old.ran_at))
        });
        if replace {
            unsuperseded.insert(failure.platform, failure);
        }
    }
    let anchor = unsuperseded.values().copied().min_by_key(|failure| {
        (
            depth[failure.commit.as_str()],
            std::cmp::Reverse(failure.ran_at),
        )
    });
    viable
        .iter()
        .filter_map(|&platform| {
            let failure = unsuperseded.get(platform).copied().or_else(|| {
                (unsuperseded.len() >= 2)
                    .then_some(anchor)
                    .flatten()
                    .filter(|anchor| !newer_pass(platform, anchor))
            })?;
            Some((platform, failure))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn measured(commit: &str, platform: &'static str, passed: bool) -> Candidate {
        Candidate {
            id: format!("{commit}-{platform}"),
            handle: None,
            number: 0,
            commit: commit.into(),
            platform,
            passed,
            output: String::new(),
            ran_at: 1,
            evidence: None,
        }
    }

    #[test]
    fn one_platform_is_local_and_a_covering_pass_overrides_extrapolation() {
        let depth = BTreeMap::from([("base", 0), ("break", 1)]);
        let mac = measured("break", "macos", false);
        let linux = measured("break", "linux", false);
        let windows = measured("base", "windows", true);
        let platforms = BTreeSet::from(["linux", "macos", "windows"]);
        let no_cover = |_: &Candidate, _: &Candidate| false;
        let covers = |_: &Candidate, _: &Candidate| true;
        assert_eq!(
            covered_platforms(&[&mac], &[], &depth, &platforms, no_cover)
                .into_keys()
                .collect::<Vec<_>>(),
            ["macos"]
        );
        assert_eq!(
            covered_platforms(&[&mac, &linux], &[&windows], &depth, &platforms, no_cover)
                .into_keys()
                .collect::<BTreeSet<_>>(),
            platforms,
        );
        assert_eq!(
            covered_platforms(&[&mac, &linux], &[&windows], &depth, &platforms, covers)
                .into_keys()
                .collect::<Vec<_>>(),
            ["linux", "macos"]
        );
        let mac_pass = measured("base", "macos", true);
        assert_eq!(
            covered_platforms(&[&mac, &linux], &[&mac_pass], &depth, &platforms, covers)
                .into_keys()
                .collect::<Vec<_>>(),
            ["linux"]
        );
    }

    #[test]
    fn a_break_reaches_only_a_lane_that_builds_its_failing_target() {
        use CompileTarget::*;
        let set = |crates: &[&str]| crates.iter().map(|c| c.to_string()).collect();
        let library = RustCompileProof {
            crates: set(&["core"]),
            ..Default::default()
        };
        let tests = RustCompileProof {
            crates: set(&["core"]),
            lib_tests: set(&["core"]),
            ..Default::default()
        };
        let every = RustCompileProof {
            crates: set(&["core"]),
            lib_tests: set(&["core"]),
            all_targets: set(&["core"]),
            replays: None,
        };
        let failed = |kinds: &[CompileTarget]| {
            CompileTargets::from([("core".to_string(), kinds.iter().copied().collect())])
        };
        for (kinds, expected) in [
            (vec![Lib], [true, true, true]),
            (vec![LibTest], [false, true, true]),
            (vec![Test], [false, false, true]),
            (vec![Bin], [false, false, true]),
            (vec![BinTest], [false, false, true]),
            (vec![Lib, LibTest], [true, true, true]),
        ] {
            let reached =
                [&library, &tests, &every].map(|proof| reaches(&failed(&kinds), None, proof));
            assert_eq!(reached, expected, "{kinds:?}");
        }
        // A lane on other crates is never reached.
        let other = CompileTargets::from([("other".to_string(), [Lib].into())]);
        assert!(!reaches(&other, None, &every));
        // A replaying lane is reached only by its own command's failures,
        // whatever their kind, and by nothing else it does not prove.
        let rerun = RustCompileProof {
            replays: Some("bun run check:rust".into()),
            ..Default::default()
        };
        let test_only = failed(&[Test]);
        assert!(reaches(&test_only, Some("bun run check:rust"), &rerun));
        assert!(!reaches(
            &test_only,
            Some("cargo test --features agy-contract"),
            &rerun
        ));
        assert!(!reaches(&failed(&[Lib, LibTest]), None, &rerun));
    }

    #[test]
    fn a_rename_from_a_diagnostic_path_or_a_lockfile_change_disarms_the_hold() {
        let roots = BTreeSet::from(["src-tauri/os/core/".into()]);
        let files = BTreeSet::from(["shared/read.rs".into()]);
        assert!(touches_compile_inputs(
            &["shared/read.rs".into(), "docs/example.rs".into()],
            &roots,
            &files,
        ));
        assert!(touches_compile_inputs(
            &["src-tauri/Cargo.lock".into()],
            &roots,
            &files,
        ));
        assert!(!touches_compile_inputs(
            &["src-tauri/os/core-other/src/read.rs".into()],
            &roots,
            &files,
        ));
    }
}
