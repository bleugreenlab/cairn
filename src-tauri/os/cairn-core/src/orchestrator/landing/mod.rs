pub mod batch_facts;
pub mod batch_seal;
pub mod bind;
pub mod checkout;
pub mod config_preflight;
pub mod file_history;
pub mod head_seal;
pub mod lost_merge;
pub mod pull_request;
pub mod record;
#[cfg(any(test, feature = "test-utils"))]
pub mod repair;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod repair;
pub mod request_branch;
pub mod store_merge;
#[cfg(any(test, feature = "test-utils"))]
#[doc(hidden)]
pub mod structural_merge;
#[cfg(not(any(test, feature = "test-utils")))]
pub(crate) mod structural_merge;
pub mod transaction;

use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};

use crate::config::project_settings::{
    landing_from, parse_project_settings, IdentifierRule, LandingMergeKind, LandingRegenerateRule,
    LandingSettings,
};

use crate::config::project_source::{resolve, ProjectConfigSource, Revision, CONFIG_REL_PATH};
use cairn_core_base::tree_readers::JjStoreTree;

struct CompiledRule {
    globs: Vec<GlobMatcher>,
    kind: Option<LandingMergeKind>,
    anchor: Option<String>,
}

#[derive(Default)]
#[doc(hidden)]
pub struct MergeRules {
    rules: Vec<CompiledRule>,
}

impl MergeRules {
    #[doc(hidden)]
    pub fn from_settings(settings: &LandingSettings) -> Self {
        let rules = settings
            .merge
            .iter()
            .map(|rule| CompiledRule {
                globs: compile_globs(&rule.paths, "merge"),
                kind: rule.merge_kind(),
                anchor: rule.anchor.clone(),
            })
            .collect();
        Self { rules }
    }

    fn rule_for(&self, path: &str) -> Option<&CompiledRule> {
        self.rules
            .iter()
            .find(|rule| rule.globs.iter().any(|glob| glob.is_match(path)))
    }

    #[doc(hidden)]
    pub fn kind_for(&self, path: &str) -> Option<LandingMergeKind> {
        self.rule_for(path).and_then(|rule| rule.kind)
    }

    #[doc(hidden)]
    pub fn merge(&self, path: &str, base: &str, ours: &str, theirs: &str) -> Option<String> {
        let rule = self.rule_for(path)?;
        match rule.kind? {
            LandingMergeKind::OrderedSet if path.ends_with(".rs") => {
                structural_merge::ordered_set_merge(base, ours, theirs)
            }
            LandingMergeKind::OrderedSet => None,
            LandingMergeKind::VersionParagraphs => {
                let anchor = rule.anchor.as_deref()?;
                structural_merge::version_paragraphs_merge(base, ours, theirs, anchor)
            }
        }
    }
}

impl MergeRules {
    pub(crate) fn proven_merge(
        &self,
        path: &str,
        base: &str,
        ours: &str,
        theirs: &str,
    ) -> Option<String> {
        let merged = self.merge(path, base, ours, theirs)?;
        if cairn_vcs::parse_gate::parse_failure(path, &merged).is_some() {
            return None;
        }
        let text = |value: &str| cairn_core_base::jj::FileContent::Text(value.to_string());
        let holds = |side: &str| {
            cairn_core_base::jj::assess_whole_file_restore(&cairn_core_base::jj::MergeSides {
                base: text(base),
                ours: text(&merged),
                theirs: text(side),
            }) == cairn_core_base::jj::RestoreVerdict::Lossless
        };
        (holds(theirs) && holds(ours)).then_some(merged)
    }
}

fn compile_globs(patterns: &[String], what: &str) -> Vec<GlobMatcher> {
    patterns
        .iter()
        .filter_map(|pattern| {
            GlobBuilder::new(pattern)
                .literal_separator(true)
                .build()
                .map_err(|error| {
                    log::warn!(
                        "landing: ignoring {what} path `{pattern}`, which is not a glob: {error}"
                    );
                })
                .ok()
                .map(|glob| glob.compile_matcher())
        })
        .collect()
}

#[derive(Default)]
#[doc(hidden)]
pub struct RegenerateRules {
    rules: Vec<(Vec<GlobMatcher>, LandingRegenerateRule)>,
}

impl RegenerateRules {
    #[doc(hidden)]
    pub fn from_settings(settings: &LandingSettings) -> Self {
        Self {
            rules: settings
                .regenerate
                .iter()
                .map(|rule| (compile_globs(&rule.paths, "regenerate"), rule.clone()))
                .collect(),
        }
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.rules.is_empty()
    }

    fn rule_index(&self, path: &str) -> Option<usize> {
        self.rules
            .iter()
            .position(|(globs, _)| globs.iter().any(|glob| glob.is_match(path)))
    }

    #[doc(hidden)]
    pub fn covers(&self, path: &str) -> bool {
        self.rule_index(path).is_some()
    }

    #[doc(hidden)]
    pub fn group<'p>(
        &self,
        paths: impl IntoIterator<Item = &'p str>,
    ) -> Option<Vec<(&LandingRegenerateRule, Vec<String>)>> {
        let mut grouped: Vec<Vec<String>> = vec![Vec::new(); self.rules.len()];
        for path in paths {
            grouped[self.rule_index(path)?].push(path.to_string());
        }
        Some(
            self.rules
                .iter()
                .zip(grouped)
                .filter(|(_, paths)| !paths.is_empty())
                .map(|((_, rule), paths)| (rule, paths))
                .collect(),
        )
    }
}

pub(crate) fn path_matches(globs: &[String], path: &str) -> bool {
    compile_globs(globs, "regenerate")
        .iter()
        .any(|glob| glob.is_match(path))
}

pub fn landing_settings_at(
    config: &ProjectConfigSource<'_>,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
) -> LandingSettings {
    let content = resolve(
        config,
        Revision::At {
            commit: rev,
            reader: &JjStoreTree { jj, store },
        },
    )
    .map_err(|error| error.to_string())
    .and_then(|resolved| {
        resolved
            .bytes
            .map(String::from_utf8)
            .transpose()
            .map_err(|error| error.to_string())
    });
    match content {
        Ok(Some(text)) => match parse_project_settings(&text) {
            Ok((settings, _needs_migration)) => landing_from(&settings),
            Err(error) => {
                log::warn!("landing: `{CONFIG_REL_PATH}` at `{rev}` does not parse; no landing rules: {error}");
                LandingSettings::default()
            }
        },
        Ok(_) => LandingSettings::default(),
        Err(error)
            if error == format!("`{CONFIG_REL_PATH}` is not UTF-8 text at revision `{rev}`") =>
        {
            LandingSettings::default()
        }
        Err(error) => {
            log::warn!(
                "landing: could not read `{CONFIG_REL_PATH}` at `{rev}`; no landing rules: {error}"
            );
            LandingSettings::default()
        }
    }
}

pub fn contribution_settings_at(
    config: &ProjectConfigSource<'_>,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
) -> Result<
    (
        Option<cairn_config::project_settings::ContributionSettings>,
        cairn_config::project_source::ConfigRevision,
    ),
    String,
> {
    let resolved = resolve(
        config,
        Revision::At {
            commit: rev,
            reader: &JjStoreTree { jj, store },
        },
    )
    .map_err(|error| error.to_string())?;
    let settings = resolved
        .bytes
        .map(String::from_utf8)
        .transpose()
        .map_err(|error| error.to_string())?
        .map(|text| parse_project_settings(&text))
        .transpose()?
        .and_then(|(settings, _)| settings.contribution);
    Ok((settings, resolved.governing))
}

#[doc(hidden)]
pub fn merge_rules_at(
    config: &ProjectConfigSource<'_>,
    jj: &cairn_core_base::jj::JjEnv,
    store: &Path,
    rev: &str,
) -> MergeRules {
    MergeRules::from_settings(&landing_settings_at(config, jj, store, rev))
}

pub fn identifier_rules(
    settings: &LandingSettings,
) -> Result<Vec<(String, IdentifierRule)>, String> {
    let mut rules = Vec::new();
    for (name, declared) in &settings.identifiers {
        match declared.rule() {
            Ok(Some(rule)) => rules.push((name.clone(), rule)),
            Ok(None) => log::warn!(
                "landing: identifier `{name}` has kind `{}`, which this build cannot bind; skipped",
                declared.kind
            ),
            Err(error) => return Err(format!("landing identifier `{name}`: {error}")),
        }
    }
    rules.sort_by_key(|(name, rule)| {
        (
            matches!(rule, IdentifierRule::VersionHeading { .. }),
            name.clone(),
        )
    });
    Ok(rules)
}
