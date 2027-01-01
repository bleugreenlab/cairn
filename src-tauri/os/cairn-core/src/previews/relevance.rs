use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};

use crate::config::project_settings::{
    parse_project_settings, PreviewRequiredSettings, ProjectSettingsFile,
};
use crate::config::project_source::{resolve, ProjectConfigSource, Revision};
use crate::orchestrator::Orchestrator;
use cairn_core_base::tree_readers::ObjectRepoTree;

pub struct PreviewRelevance {
    impact: Vec<GlobMatcher>,
    exclude: Vec<GlobMatcher>,
}

impl PreviewRelevance {
    pub fn from_settings(settings: &ProjectSettingsFile) -> Result<Self, String> {
        match &settings.previews {
            Some(previews) => Self::compile(&previews.required),
            None => Ok(Self {
                impact: Vec::new(),
                exclude: Vec::new(),
            }),
        }
    }

    fn compile(globs_config: &PreviewRequiredSettings) -> Result<Self, String> {
        globs_config.validate()?;
        fn globs(patterns: &[String], field: &str) -> Result<Vec<GlobMatcher>, String> {
            patterns
                .iter()
                .map(|pattern| {
                    if pattern.is_empty()
                        || pattern.starts_with('/')
                        || pattern.contains('\\')
                        || pattern.split('/').any(|part| part == ".." || part == ".")
                    {
                        return Err(format!(
                            "previews.required.{field}: not a repository-relative glob: {pattern}"
                        ));
                    }
                    GlobBuilder::new(pattern)
                        .literal_separator(true)
                        .build()
                        .map(|glob| glob.compile_matcher())
                        .map_err(|error| format!("previews.required.{field}: {pattern}: {error}"))
                })
                .collect()
        }
        Ok(Self {
            impact: globs(&globs_config.impact, "impact")?,
            exclude: globs(&globs_config.exclude, "exclude")?,
        })
    }

    pub fn matches<'a>(&self, paths: impl IntoIterator<Item = &'a str>) -> bool {
        paths.into_iter().any(|path| {
            self.impact.iter().any(|glob| glob.is_match(path))
                && !self.exclude.iter().any(|glob| glob.is_match(path))
        })
    }
}

pub fn settings_at(
    source: &ProjectConfigSource<'_>,
    repo: &Path,
    target_rev: &str,
) -> Result<PreviewRelevance, String> {
    let resolved = resolve(
        source,
        Revision::At {
            commit: target_rev,
            reader: &ObjectRepoTree {
                repo: repo.to_path_buf(),
            },
        },
    )
    .map_err(|error| error.to_string())?;
    let settings = match resolved.bytes {
        Some(bytes) => {
            let text = String::from_utf8(bytes).map_err(|error| error.to_string())?;
            parse_project_settings(&text)?.0
        }
        None => ProjectSettingsFile::default(),
    };
    PreviewRelevance::from_settings(&settings)
}

pub async fn for_landing(
    orch: &Orchestrator,
    project: &str,
    repo: &Path,
    default_branch: &str,
    base: &str,
    candidate: &str,
) -> Option<bool> {
    let judged = async {
        let trusted = cairn_core_base::diff::live_branch_range(
            &orch.jj_binary_path,
            &orch.config_dir,
            repo,
            default_branch,
            default_branch,
        )
        .await?;
        let db = cairn_core_base::routing::owning_db_for_project(&orch.db, project)
            .await
            .map_err(|error| error.to_string())?;
        let config = cairn_core_base::project_source_context::ProjectSourceContext::load_in(
            &db,
            &orch.config_dir,
            project,
        )
        .await?;
        let relevance = settings_at(&config.source(), repo, &trusted.tip)?;
        let objects = cairn_core_base::storage::ObjectStore::new(repo, None)
            .map_err(|error| format!("read the landed diff: {error}"))?;
        let changed = cairn_core_base::storage::range_changed_paths(&objects, base, candidate)?;
        Ok::<_, String>(relevance.matches(changed.iter().map(String::as_str)))
    };
    match judged.await {
        Ok(relevant) => Some(relevant),
        Err(error) => {
            tracing::warn!(%error, project, "could not judge whether a landing's diff is previewable");
            None
        }
    }
}
