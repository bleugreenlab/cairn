use std::path::{Path, PathBuf};

use crate::config::project_settings::{
    judge_landing_config, LandingConfigJudgement, UnreadableConfigCost, UnreadableProjectConfig,
    UnsupportedCheck,
};

use crate::orchestrator::Orchestrator;
use cairn_core_base::merge_requests::context::LandingSubject;
use cairn_core_base::project_source_context::ProjectSourceContext;

use crate::config::project_source::{resolve, ProjectConfigSource, Revision, CONFIG_REL_PATH};
use cairn_core_base::tree_readers::ObjectRepoTree;

pub async fn preflight_landing_config(
    orch: &Orchestrator,
    merge_context: &LandingSubject,
    target_tip: &str,
    landing: &str,
) -> Result<Option<String>, String> {
    let db = cairn_core_base::routing::owning_db_for_project(&orch.db, &merge_context.project_id)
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

fn unreadable_config_refusal(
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

fn needs_newer_build_notice(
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
