//! Whether a diff changes what a branch preview shows: the one impact predicate
//! behind the PR card's Preview section and the adoption metric landing
//! journals. Relevance is evidence about a diff, never a condition on merging
//! it: no answer here, including an error, holds a landing.
use std::path::Path;

use globset::{GlobBuilder, GlobMatcher};

use crate::config::project_settings::{
    parse_project_settings, PreviewRequiredSettings, ProjectSettingsFile,
};
use crate::config::project_source::{resolve, ProjectConfigSource, Revision};
use crate::config::tree_readers::ObjectRepoTree;
use crate::orchestrator::Orchestrator;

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

/// Read the committed policy at a caller-pinned trusted default-branch revision.
/// Never pass a candidate branch revision. Absence opts out; read/parse errors do not.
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

/// Resolve the branch's diff and target policy from the same live range.
pub async fn for_branch(
    orch: &Orchestrator,
    project_id: &str,
    branch: &str,
) -> Result<bool, String> {
    let db = cairn_core_base::projects::crud::owning_db(&orch.db, project_id)
        .await
        .map_err(|error| error.to_string())?;
    let project = cairn_core_base::projects::crud::get_db(&db, project_id)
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

/// Whether the trusted default branch's preview policy matches the diff
/// `base..candidate` a landing publishes, for the adoption metric's
/// denominator. Configuration comes from the trusted default branch, never
/// the candidate's. `None` when it cannot be judged: the landing records the
/// fact as unknown and lands regardless.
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
        let config = crate::config::project_source_context::ProjectSourceContext::load_in(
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_and_configured_globs_use_the_same_predicate() {
        let absent = PreviewRelevance::from_settings(&ProjectSettingsFile::default()).unwrap();
        assert!(!absent.matches(["src/App.tsx", "packages/ui/src/index.ts"]));
        for yaml in ["{}", "defaultBranch: main"] {
            let (settings, _) = parse_project_settings(yaml).unwrap();
            assert!(!PreviewRelevance::from_settings(&settings)
                .unwrap()
                .matches(["src/App.tsx", "packages/ui/src/index.ts"]));
        }
        let (settings, _) = parse_project_settings("previews: {}").unwrap();
        let default = PreviewRelevance::from_settings(&settings).unwrap();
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
        let custom = PreviewRelevance::from_settings(&settings).unwrap();
        assert!(custom.matches(["src/components/index.tsx"]));
        assert!(custom.matches(["packages/ui/main.css"]));
        assert!(!custom.matches(["packages/ui/nested/main.css"]));
        assert!(!custom.matches(["src/components/generated/index.tsx"]));
        assert!(!custom.matches(["src/index.tsx"]));
        let roundtrip = serde_yaml::to_string(&settings).unwrap();
        let (settings, _) = parse_project_settings(&roundtrip).unwrap();
        assert!(PreviewRelevance::from_settings(&settings)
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
            let policy = PreviewRelevance::from_settings(&settings).unwrap();
            assert!(policy.matches(["src/index.ts"]));
            assert!(!policy.matches(["src/index.test.ts"]));
        }
        let (settings, _) = parse_project_settings("previews: {required: {impact: []}}").unwrap();
        assert!(!PreviewRelevance::from_settings(&settings)
            .unwrap()
            .matches(["src/index.ts"]));
        let (settings, _) = parse_project_settings("previews: {required: {exclude: []}}").unwrap();
        assert!(PreviewRelevance::from_settings(&settings)
            .unwrap()
            .matches(["src/index.test.ts"]));
        for pattern in ["[", "../src/**", "/src/**"] {
            let yaml = format!("previews: {{required: {{impact: ['{pattern}']}}}}");
            assert!(parse_project_settings(&yaml).is_err());
        }
    }

    /// No configuration key can turn relevance back into a merge condition:
    /// the section admits only its impact globs.
    #[test]
    fn the_previews_section_has_no_hold_switch() {
        for yaml in [
            "previews: {hold: true}",
            "previews: {required: {hold: true}}",
            "previews: {gate: true}",
        ] {
            assert!(parse_project_settings(yaml).is_err(), "{yaml}");
        }
    }

    /// Over a real non-colocated store: the trusted default-branch policy
    /// judges the landed diff, a target with no `previews` section or no
    /// config judges nothing relevant, a backend-only diff is not relevant, and
    /// a workspace-config project reads its own store rather than the tree.
    #[tokio::test]
    #[serial_test::serial(jj)]
    async fn landing_relevance_reads_the_trusted_policy_over_the_real_store() {
        use cairn_core_base::jj::tests::{git, git_stdout, init_project, jj_bin};
        let Some(bin) = jj_bin() else {
            eprintln!("skipping preview relevance real-store test: jj not resolvable");
            return;
        };
        let repo = tempfile::TempDir::new().unwrap();
        init_project(repo.path());
        let commit = |path: &str, body: &str| {
            let file = repo.path().join(path);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(file, body).unwrap();
            git(repo.path(), &["add", "-A"]);
            git(repo.path(), &["commit", "-q", "-m", path]);
        };
        let head = || git_stdout(repo.path(), &["rev-parse", "HEAD"]);
        commit("src/App.tsx", "export default 0;\n");
        git(repo.path(), &["branch", "no-config"]);
        commit(".cairn/config.yaml", "defaultBranch: main\n");
        git(repo.path(), &["branch", "without-previews"]);
        commit(".cairn/config.yaml", "previews: {}\n");
        let base = head();
        git(repo.path(), &["checkout", "-q", "-b", "agent/ui"]);
        commit("src/App.tsx", "export default 1;\n");
        let ui_tip = head();
        git(repo.path(), &["checkout", "-q", "main"]);
        git(repo.path(), &["checkout", "-q", "-b", "agent/backend"]);
        commit("src-tauri/lib.rs", "fn f() {}\n");
        let backend_tip = head();
        git(repo.path(), &["checkout", "-q", "main"]);

        let db =
            cairn_core_base::storage::migrated_test_db("preview-relevance-real-store.db").await;
        db.execute(
            "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, created_at, updated_at) \
             VALUES ('proj-1', 'default', 'Project', 'proj', ?1, 'main', 1, 1)",
            (repo.path().to_string_lossy().into_owned(),),
        )
        .await
        .unwrap();
        let config = tempfile::tempdir().unwrap();
        let index =
            cairn_core_base::storage::SearchIndex::open_or_create(config.path().join("search"))
                .unwrap();
        let orch = Orchestrator::builder(
            std::sync::Arc::new(cairn_core_base::db::DbState::new(
                std::sync::Arc::new(db),
                std::sync::Arc::new(index),
            )),
            std::sync::Arc::new(
                cairn_core_base::services::testing::TestServicesBuilder::new()
                    .with_git(cairn_core_base::services::RealGitClient)
                    .build(),
            ),
            config.path().to_path_buf(),
            crate::surface_testing::surface_ports(),
        )
        .jj_binary_path(bin)
        .build();
        let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
        let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, repo.path());
        cairn_core_base::jj::ensure_project_store(&jj, &store, repo.path()).unwrap();
        let judge = |default_branch: &'static str, tip: String| {
            let (orch, repo, base) = (&orch, repo.path(), base.clone());
            async move { for_landing(orch, "proj-1", repo, default_branch, &base, &tip).await }
        };

        for target in ["no-config", "without-previews"] {
            assert_eq!(judge(target, ui_tip.clone()).await, Some(false), "{target}");
        }
        assert_eq!(judge("main", backend_tip).await, Some(false));
        assert_eq!(judge("main", ui_tip.clone()).await, Some(true));
        assert_eq!(
            judge("no-such-branch", ui_tip.clone()).await,
            None,
            "an unjudgeable diff is unknown, not a refusal"
        );

        let creator = cairn_common::identity::PrincipalRef::Machine {
            device_id: "config-operator".into(),
        };
        let config_store = cairn_core_base::project_config_store::ProjectConfigStore::initialize(
            &orch.config_dir,
            "proj-1",
            &creator,
        )
        .unwrap();
        let empty = config_store.snapshot().unwrap();
        config_store
            .transaction(
                empty.sha(),
                &creator,
                "Narrow preview policy",
                &[cairn_core_base::project_config_store::StoreEffect::Write {
                    path: "config.yaml".into(),
                    bytes: b"previews: { required: { impact: [] } }".to_vec(),
                }],
            )
            .unwrap();
        orch.db
            .local
            .execute(
                "UPDATE projects SET config_source = 'workspace' WHERE id = 'proj-1'",
                (),
            )
            .await
            .unwrap();
        assert_eq!(judge("main", ui_tip).await, Some(false));
        assert!(!for_branch(&orch, "proj-1", "agent/ui").await.unwrap());
    }
}
