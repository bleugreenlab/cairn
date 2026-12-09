//! What the running build would make of the `.cairn/config.yaml` a landing
//! puts on the default branch.
//!
//! The app reads the default branch's copy of that file from the project
//! checkout, and the app can be older than the file: a merge can land a word
//! the build was compiled without. A check that uses such a word is set aside
//! as unsupported, so the cost is bounded, but until the app is rebuilt that
//! check silently does not run. A file the build cannot load at all costs much
//! more: every execution in the project, or every check and the Settings page.
//!
//! So a default-branch landing that changes the file is judged by the build
//! that will read it, before anything moves. A file that would stop loading is
//! refused. A file that loads but sets checks aside lands, and the reply names
//! each one and says the app needs a rebuild: refusing it would forbid landing
//! a new cadence together with the code that reads it, which is the ordinary
//! way a cadence is added. The judgement itself is cairn-config's
//! [`judge_landing_config`]; this module reads the three sides and words it.
//!
//! Only an in-tree project's config travels with a landing. A workspace-held
//! project's config lives in its config store, so a `.cairn/config.yaml` in
//! the landed tree is inert content and is never read here.

use std::path::{Path, PathBuf};

use crate::config::project_settings::{
    judge_landing_config, LandingConfigJudgement, UnreadableConfigCost, UnreadableProjectConfig,
    UnsupportedCheck,
};

use super::context::LandingSubject;
use crate::config::project_source_context::ProjectSourceContext;
use crate::orchestrator::Orchestrator;

use crate::config::project_source::{resolve, ProjectConfigSource, Revision, CONFIG_REL_PATH};
use crate::config::tree_readers::ObjectRepoTree;

/// Judge the config a landing on the default branch would put there. `Ok(None)`
/// has nothing to say; `Ok(Some(notice))` lands, and the notice is for whoever
/// merged; `Err` is the refusal, worded for the caller.
///
/// Advisory on its own failures, like the parse gate: a side that cannot be
/// read decides nothing, and the landing proceeds as it would have.
///
/// It judges exactly what would land: `landing`, the merge result built on
/// the prepared target commit `target_tip`. Never the moving branch names,
/// which may have moved since. Preparation carried the source onto
/// `target_tip`, so that commit is also the source's fork point from the
/// target: nothing is resolved through jj (whose loader may settle
/// operations), and only the two exact commits are read, through Git.
pub(super) async fn preflight_landing_config(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    target_tip: &str,
    landing: &str,
) -> Result<Option<String>, String> {
    let db = crate::execution::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
        .await
        .map_err(|error| error.to_string())?;
    let config = ProjectSourceContext::load_in(&db, &orch.config_dir, &merge_context.project_id)
        .await
        .map_err(|error| {
            format!(
                "Refusing to merge `{}` into `{}`: the project's config source could not be \
                 selected, so whether the landing changes its config is unknown: {error}",
                merge_context.source_branch, merge_context.target_branch
            )
        })?;
    if config.is_workspace() {
        return Ok(None);
    }
    let repository = PathBuf::from(&merge_context.repo_path);
    let (source, target) = (
        merge_context.source_branch.clone(),
        merge_context.target_branch.clone(),
    );
    let judgement = {
        let (target_tip, landing) = (target_tip.to_string(), landing.to_string());
        tokio::task::spawn_blocking(move || {
            let sides = ConfigSides::read(&config.source(), &repository, &target_tip, &landing)?;
            Some(judge_landing_config(
                sides.fork.as_deref(),
                sides.target.as_deref(),
                sides.head.as_deref(),
            ))
        })
        .await
        .ok()
        .flatten()
    };
    match judgement {
        None | Some(LandingConfigJudgement::Unaffected) => Ok(None),
        Some(LandingConfigJudgement::Unreadable(unreadable)) => {
            Err(unreadable_config_refusal(&source, &target, &unreadable))
        }
        Some(LandingConfigJudgement::NeedsNewerBuild(unsupported)) => {
            let notice = needs_newer_build_notice(&unsupported);
            log::warn!("merging `{source}` into `{target}`: {notice}");
            Ok(Some(notice))
        }
    }
}

/// The file's content at the source's fork point from the target (the
/// prepared target itself), on the target, and in the landing; `None` where
/// the file is absent.
struct ConfigSides {
    fork: Option<Vec<u8>>,
    target: Option<Vec<u8>>,
    head: Option<Vec<u8>>,
}

impl ConfigSides {
    fn read(
        config: &ProjectConfigSource<'_>,
        repository: &Path,
        target_tip: &str,
        head: &str,
    ) -> Option<Self> {
        // The managed store shares the project repository's objects, so its
        // commits are read there.
        let read = |commit: &str| {
            resolve(
                config,
                Revision::At { commit, reader: &ObjectRepoTree { repo: repository.to_path_buf() } },
            ).map(|resolved| resolved.bytes)
            .map_err(|error| {
                log::warn!(
                    "config preflight: could not read {CONFIG_REL_PATH} at {commit}, so the landing \
                     is not judged: {error}"
                );
            })
            .ok()
        };
        let target = read(target_tip)?;
        Some(Self {
            fork: target.clone(),
            target,
            head: read(head)?,
        })
    }
}

pub(super) fn unreadable_config_refusal(
    source: &str,
    target: &str,
    unreadable: &UnreadableProjectConfig,
) -> String {
    let cost = match unreadable.cost {
        UnreadableConfigCost::EveryExecution => {
            "once it lands, every batch, check lane, and terminal in this project is refused \
             until the file is fixed or the app is rebuilt from a revision that reads it"
        }
        UnreadableConfigCost::ChecksAndSettings => {
            "once it lands, no check is planned for any commit carrying it, and the project's \
             terminals and Settings do not load, until the file is fixed or the app is rebuilt \
             from a revision that reads it"
        }
    };
    format!(
        "Refusing to merge `{source}` into `{target}`: the {CONFIG_REL_PATH} it would land cannot be \
         read by the Cairn build that is running, and `{target}`'s copy can. The app reads \
         `{target}`'s copy, so {cost}. `{target}` was not advanced.\n\
         This build says: {reason}\n\
         Fix the file on `{source}` with ordinary edits, commit, then merge again. If the file is \
         right and this build is too old for it, rebuild the app from a revision that reads it \
         first.",
        reason = unreadable.reason.trim(),
    )
}

/// The sentence a landing carries when the config it lands sets checks aside.
pub(super) fn needs_newer_build_notice(
    unsupported: &std::collections::BTreeMap<String, UnsupportedCheck>,
) -> String {
    let named: Vec<String> = unsupported
        .iter()
        .map(|(name, check)| format!("`{name}` (`{}: {}`)", check.field, check.value))
        .collect();
    let checks = match named.as_slice() {
        [only] => only.clone(),
        [rest @ .., last] => format!("{} and {last}", rest.join(", ")),
        [] => String::new(),
    };
    format!(
        "This config needs a newer build than the one running: {checks} will not run until the \
         app is rebuilt."
    )
}
