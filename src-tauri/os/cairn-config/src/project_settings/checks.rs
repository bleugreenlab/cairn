use cairn_common::wire_vocabulary::{platforms_admit, PlatformSpec};
use std::collections::{BTreeMap, HashMap};

use super::load::{load_project_settings_file, untrusted_checkout};
use super::repo_paths::validate_repo_glob;
use super::schema::{CheckBudgets, ProjectSettingsFile};
use crate::models::{CheckCommand, CheckPolicy, CheckWhen, UnsupportedCheck};
use crate::project_source::ProjectConfigSource;

const MAIN_ONLY_UNRUN: &str = "`when: main` needs a `mainCadence` block: no branch wave \
     runs a main-only check, so without one nothing would ever run it";
const MAIN_ONLY_GATE: &str = "`policy: gate` cannot be `when: main`: a gate bites only \
     through a verdict on the exact branch tip, and a main-only check never produces one";

const HANDOFF_GATE: &str = "`policy: gate` cannot be `when: handoff`: a handoff check \
     has no verdict at the branch tip until the PR artifact is written, so a gate would \
     bite on nothing before handoff";

const BATCH_GATE: &str = "`policy: gate` cannot be `when: batch`: an ordinary branch may never \
     run a batch check, so a gate would have no verdict to read. An armed merge of the batch \
     pull request already waits for it";

const MAIN_IMPACT_UNRUN: &str = "`mainImpact` needs a `mainCadence` block: its globs start \
     only the main cadence, so without one nothing would ever run on them";
const MAIN_IMPACT_UNKEYED: &str = "`mainImpact` needs `impact` or `scope`: a check that \
     declares neither already keys on, and starts for, the whole tree";

pub(super) fn validate_check_cadence(check: &CheckCommand) -> Result<(), String> {
    if check.when == CheckWhen::Handoff && check.policy == CheckPolicy::Gate {
        return Err(HANDOFF_GATE.to_string());
    }
    if check.when == CheckWhen::Batch && check.policy == CheckPolicy::Gate {
        return Err(BATCH_GATE.to_string());
    }
    if !check.main_impact.is_empty() {
        if check.main_cadence.is_none() {
            return Err(MAIN_IMPACT_UNRUN.to_string());
        }
        if check.impact.is_none() && check.scope.is_none() {
            return Err(MAIN_IMPACT_UNKEYED.to_string());
        }
        for glob in &check.main_impact {
            validate_repo_glob(glob).map_err(|error| format!("mainImpact: {error}"))?;
        }
    }
    if let Some(platform) = check.main_cadence.as_ref().and_then(|cadence| {
        cadence
            .platforms
            .iter()
            .find(|platform| platform.contains('/'))
    }) {
        return Err(format!(
            "`mainCadence.platforms` names operating systems: write `{}` instead of `{platform}`. \
             The lane already runs only on an architecture the check's `verdictPlatforms` counts",
            PlatformSpec::of(platform.trim()).os
        ));
    }
    if check.when != CheckWhen::Main {
        return Ok(());
    }
    if check.main_cadence.is_none() {
        return Err(MAIN_ONLY_UNRUN.to_string());
    }
    if check.policy == CheckPolicy::Gate {
        return Err(MAIN_ONLY_GATE.to_string());
    }
    Ok(())
}

pub(super) fn validate_check_cross_targets(check: &CheckCommand) -> Result<(), String> {
    if check.cross_targets.is_empty() {
        return Ok(());
    }
    let Some(platforms) = check.verdict_platforms.as_ref() else {
        return Err("crossTargets needs verdictPlatforms: a cross-target verdict counts only as one of its platforms".into());
    };
    if !platforms
        .iter()
        .any(|platform| PlatformSpec::of(platform).os == "linux")
    {
        return Err(format!(
            "crossTargets needs linux in verdictPlatforms [{}]: every cross target is a Linux triple",
            platforms.join(", ")
        ));
    }
    let mut seen: Vec<(&str, &str)> = Vec::new();
    for target in &check.cross_targets {
        if !matches!(
            target.triple.strip_suffix("-unknown-linux-gnu"),
            Some("x86_64") | Some("aarch64")
        ) {
            return Err(format!(
                "crossTargets triple `{}` is not a supported Linux triple: only x86_64 and aarch64 have sysroot locks",
                target.triple
            ));
        }
        if !platforms_admit(platforms, "linux", target.triple.split('-').next()) {
            return Err(format!(
                "crossTargets triple `{}` builds an architecture verdictPlatforms [{}] does not count",
                target.triple,
                platforms.join(", ")
            ));
        }
        if !cairn_domain::VERDICT_PLATFORMS.contains(&target.host_os.as_str()) {
            return Err(format!(
                "crossTargets hostOs `{}` is not one of {}",
                target.host_os,
                cairn_domain::VERDICT_PLATFORMS.join(", ")
            ));
        }
        if target.host_os == "linux" {
            return Err(
                "crossTargets hostOs must not be linux: a Linux host runs the triple natively"
                    .into(),
            );
        }
        if target.sysroot_digest.len() != 64
            || !target
                .sysroot_digest
                .bytes()
                .all(|byte| byte.is_ascii_hexdigit() && !byte.is_ascii_uppercase())
        {
            return Err(format!(
                "crossTargets sysrootDigest for `{}` must be 64 lowercase hex characters",
                target.triple
            ));
        }
        if seen.contains(&(target.host_os.as_str(), target.triple.as_str())) {
            return Err(format!(
                "crossTargets declares `{}` for hostOs `{}` twice",
                target.triple, target.host_os
            ));
        }
        seen.push((target.host_os.as_str(), target.triple.as_str()));
    }
    Ok(())
}

// WHY: the when:write runner calls this on every sealed commit against the live
// checkout, so it must never migrate or write.
pub fn load_checks(source: &ProjectConfigSource<'_>) -> Option<HashMap<String, CheckCommand>> {
    load_checks_contract(source).map(|contract| contract.checks)
}

#[derive(Debug, Clone, Default)]
pub struct ChecksContract {
    pub checks: HashMap<String, CheckCommand>,
    pub extra_inputs: HashMap<String, Vec<String>>,
    pub unsupported: BTreeMap<String, UnsupportedCheck>,
    pub budgets: CheckBudgets,
}

pub fn load_checks_contract(source: &ProjectConfigSource<'_>) -> Option<ChecksContract> {
    if untrusted_checkout(source).is_some() {
        return None;
    }
    let (file, _) = load_project_settings_file(source).ok()?;
    checks_contract_from(file)
}

pub fn checks_contract_from(file: ProjectSettingsFile) -> Option<ChecksContract> {
    let checks = file.checks?;
    Some(ChecksContract {
        checks,
        extra_inputs: file.extra_inputs.unwrap_or_default(),
        unsupported: file.unsupported_checks,
        budgets: file.check_budgets.unwrap_or_default(),
    })
}
