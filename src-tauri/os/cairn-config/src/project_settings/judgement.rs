use std::collections::BTreeMap;
use std::path::Path;

use super::execution_policy::execution_project_policy_from;
use super::parse::parse_project_settings_under;
use crate::models::{CheckVocabulary, UnsupportedCheck};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum UnreadableConfigCost {
    EveryExecution,
    ChecksAndSettings,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UnreadableProjectConfig {
    pub cost: UnreadableConfigCost,
    pub reason: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProjectConfigReading {
    Readable {
        unsupported: BTreeMap<String, UnsupportedCheck>,
    },
    Unreadable(UnreadableProjectConfig),
}

pub fn read_project_config(content: Option<&[u8]>) -> ProjectConfigReading {
    read_project_config_under(content, &CheckVocabulary::this_build())
}

fn read_project_config_under(
    content: Option<&[u8]>,
    vocabulary: &CheckVocabulary,
) -> ProjectConfigReading {
    let Some(bytes) = content else {
        return ProjectConfigReading::Readable {
            unsupported: BTreeMap::new(),
        };
    };
    let unreadable =
        |cost, reason| ProjectConfigReading::Unreadable(UnreadableProjectConfig { cost, reason });
    let path = Path::new(crate::project_source::CONFIG_REL_PATH);
    if let Err(reason) = execution_project_policy_from(path, bytes) {
        return unreadable(UnreadableConfigCost::EveryExecution, reason);
    }
    let content = String::from_utf8_lossy(bytes);
    match parse_project_settings_under(&content, vocabulary) {
        Ok((settings, _)) => ProjectConfigReading::Readable {
            unsupported: settings.unsupported_checks,
        },
        Err(reason) => unreadable(UnreadableConfigCost::ChecksAndSettings, reason),
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum LandingConfigJudgement {
    Unaffected,
    Unreadable(UnreadableProjectConfig),
    NeedsNewerBuild(BTreeMap<String, UnsupportedCheck>),
}

pub fn judge_landing_config(
    fork: Option<&[u8]>,
    target: Option<&[u8]>,
    head: Option<&[u8]>,
) -> LandingConfigJudgement {
    judge_landing_config_under(fork, target, head, &CheckVocabulary::this_build())
}

pub(super) fn judge_landing_config_under(
    fork: Option<&[u8]>,
    target: Option<&[u8]>,
    head: Option<&[u8]>,
    vocabulary: &CheckVocabulary,
) -> LandingConfigJudgement {
    if head == fork {
        return LandingConfigJudgement::Unaffected;
    }
    let on_target = read_project_config_under(target, vocabulary);
    match read_project_config_under(head, vocabulary) {
        ProjectConfigReading::Unreadable(unreadable) => match on_target {
            ProjectConfigReading::Unreadable(_) => LandingConfigJudgement::Unaffected,
            ProjectConfigReading::Readable { .. } => LandingConfigJudgement::Unreadable(unreadable),
        },
        ProjectConfigReading::Readable { mut unsupported } => {
            if let ProjectConfigReading::Readable {
                unsupported: already,
            } = on_target
            {
                unsupported.retain(|name, check| {
                    already.get(name).is_none_or(|before| {
                        (&before.field, &before.value) != (&check.field, &check.value)
                    })
                });
            }
            if unsupported.is_empty() {
                LandingConfigJudgement::Unaffected
            } else {
                LandingConfigJudgement::NeedsNewerBuild(unsupported)
            }
        }
    }
}
