//! One impact predicate for the preview card and the landing precondition.
use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};

use crate::config::project_settings::{
    parse_project_settings, PreviewRequiredSettings, ProjectSettingsFile,
};
use crate::config::project_source::{resolve, ProjectConfigSource, Revision};
use crate::config::tree_readers::ObjectRepoTree;
use crate::orchestrator::Orchestrator;

pub struct PreviewRequirement {
    impact: Vec<GlobMatcher>,
    exclude: Vec<GlobMatcher>,
}

impl PreviewRequirement {
    pub fn from_settings(settings: &ProjectSettingsFile) -> Result<Self, String> {
        match &settings.previews {
            Some(previews) => Self::compile(&previews.required),
            None => Ok(Self {
                impact: Vec::new(),
                exclude: Vec::new(),
            }),
        }
    }

    fn compile(required: &PreviewRequiredSettings) -> Result<Self, String> {
        required.validate()?;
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
            impact: globs(&required.impact, "impact")?,
            exclude: globs(&required.exclude, "exclude")?,
        })
    }

    pub fn matches<'a>(&self, paths: impl IntoIterator<Item = &'a str>) -> bool {
        paths.into_iter().any(|path| {
            self.impact.iter().any(|glob| glob.is_match(path))
                && !self.exclude.iter().any(|glob| glob.is_match(path))
        })
    }
}

/// Read the committed policy at a caller-pinned trusted default-branch revision.
/// Never pass a candidate branch revision. Absence opts out; read/parse errors do not.
pub fn settings_at(
    source: &ProjectConfigSource<'_>,
    repo: &Path,
    target_rev: &str,
) -> Result<PreviewRequirement, String> {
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
    PreviewRequirement::from_settings(&settings)
}

/// Resolve the branch's diff and target policy from the same live range.
pub async fn for_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<bool, String> {
    let db = crate::projects::crud::owning_db(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = crate::projects::crud::get_db(&db, project_id)
        .await
        .map_err(|error| error.to_string())?
        .ok_or_else(|| format!("no project {project_id}"))?;
    let repo = Path::new(&project.repo_path);
    let (range, changed) = super::lifecycle::branch_changes(
        orch,
        repo,
        branch,
        project.default_branch.as_deref().unwrap_or("main"),
    )
    .await?;
    let config = crate::config::project_source_context::ProjectSourceContext::load_in(
        &db,
        &orch.config_dir,
        project_id,
    )
    .await?;
    Ok(settings_at(&config.source(), repo, &range.target_head)?
        .matches(changed.iter().map(String::as_str)))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_configured_globs_use_the_same_predicate() {
        let absent = PreviewRequirement::from_settings(&ProjectSettingsFile::default()).unwrap();
        assert!(!absent.matches(["src/App.tsx", "packages/ui/src/index.ts"]));
        for yaml in ["{}", "defaultBranch: main"] {
            let (settings, _) = parse_project_settings(yaml).unwrap();
            assert!(!PreviewRequirement::from_settings(&settings)
                .unwrap()
                .matches(["src/App.tsx", "packages/ui/src/index.ts"]));
        }
        let (settings, _) = parse_project_settings("previews: {}").unwrap();
        let default = PreviewRequirement::from_settings(&settings).unwrap();
        assert!(default.matches(["src/components/PrJobView.tsx"]));
        assert!(default.matches(["docs/x.md", "packages/ui/src/index.ts"]));
        for path in [
            "src-tauri/os/cairn-core/src/lib.rs",
            "src/PrJobView.test.tsx",
            "src/__tests__/x.ts",
        ] {
            assert!(!default.matches([path]), "{path}");
        }
        assert!(!default.matches([]));
        let (settings, _) = parse_project_settings(
            "previews:\n  required:\n    impact: ['src/components/**', 'packages/ui/*.css']\n    exclude: ['**/generated/**']\n"
        ).unwrap();
        let custom = PreviewRequirement::from_settings(&settings).unwrap();
        assert!(custom.matches(["src/components/index.tsx"]));
        assert!(custom.matches(["packages/ui/main.css"]));
        assert!(!custom.matches(["packages/ui/nested/main.css"]));
        assert!(!custom.matches(["src/components/generated/index.tsx"]));
        assert!(!custom.matches(["src/index.tsx"]));
        let roundtrip = serde_yaml::to_string(&settings).unwrap();
        let (settings, _) = parse_project_settings(&roundtrip).unwrap();
        assert!(PreviewRequirement::from_settings(&settings)
            .unwrap()
            .matches(["src/components/a.ts"]));
    }

    #[test]
    fn omitted_fields_default_but_empty_lists_are_deliberate() {
        for yaml in [
            "previews: {}",
            "previews: {required: {}}",
            "previews: {required: {impact: ['src/**']}}",
        ] {
            let (settings, _) = parse_project_settings(yaml).unwrap();
            let policy = PreviewRequirement::from_settings(&settings).unwrap();
            assert!(policy.matches(["src/index.ts"]));
            assert!(!policy.matches(["src/index.test.ts"]));
        }
        let (settings, _) = parse_project_settings("previews: {required: {impact: []}}").unwrap();
        assert!(!PreviewRequirement::from_settings(&settings)
            .unwrap()
            .matches(["src/index.ts"]));
        let (settings, _) = parse_project_settings("previews: {required: {exclude: []}}").unwrap();
        assert!(PreviewRequirement::from_settings(&settings)
            .unwrap()
            .matches(["src/index.test.ts"]));
        for pattern in ["[", "../src/**", "/src/**"] {
            let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
            assert!(parse_project_settings(&yaml).is_err());
        }
    }
}
