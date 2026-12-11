use std::collections::{BTreeMap, BTreeSet};

use super::Candidate;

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
    let newer_pass = |platform: &str, failure: &Candidate| {
        let Some(failure_depth) = depth.get(failure.commit.as_str()) else {
            return false;
        };
        passes.iter().any(|pass| {
            pass.platform == platform
                && depth
                    .get(pass.commit.as_str())
                    .is_some_and(|d| d < failure_depth)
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
