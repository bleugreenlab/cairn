use std::sync::Arc;

use cairn_config::library::{ProjectLayer, ProjectTrust};
use cairn_uri::{parse_uri, LibraryKind, ResourceKind};

use cairn_config::library::LibraryRoots;
use cairn_core::models::SearchContentType;
use cairn_core::models::SearchFilters;
use cairn_core::search::resource::Names;
use cairn_core::search::sources::library::{read_documents, stamp, LibraryDefinitions, SOURCE};
use cairn_core_base::storage::SearchIndex;
use cairn_core_base::storage::{DbResult, LocalDb};
use cairn_db::storage::{ExternalDoc, ExternalSource};
use std::path::Path;

fn skill(root: &Path, id: &str, body: &str) {
    let dir = root.join("skills").join(id);
    std::fs::create_dir_all(&dir).unwrap();
    std::fs::write(
        dir.join("SKILL.md"),
        format!("---\nname: {id}\ndescription: Use when testing {id}.\n---\n\n{body}\n"),
    )
    .unwrap();
}

fn project_layer(root: &Path, trust: ProjectTrust) -> ProjectLayer {
    ProjectLayer {
        key: "proj".to_string(),
        path: root.to_path_buf(),
        definitions_root: root.join(".cairn"),
        trust,
        pinned: false,
    }
}

fn keys(documents: &[ExternalDoc]) -> Vec<(SearchContentType, String)> {
    let mut keys: Vec<_> = documents
        .iter()
        .map(|doc| (doc.content_type.clone(), doc.key.clone()))
        .collect();
    keys.sort_by(|a, b| a.1.cmp(&b.1));
    keys
}

#[test]
fn a_workspace_skill_is_found_at_its_library_address() {
    let workspace = tempfile::tempdir().unwrap();
    skill(
        workspace.path(),
        "ast-helper",
        "Run an ast-grep pattern over the tree.",
    );
    let documents = read_documents(&LibraryRoots::workspace(workspace.path()), None);
    assert_eq!(
        keys(&documents),
        [(SearchContentType::Skill, "ast-helper".to_string())]
    );
    assert!(documents[0].body.contains("ast-grep pattern"));
    assert!(documents[0]
        .title
        .starts_with("ast-helper: Use when testing"));
    let address = "cairn://skills/ast-helper";
    assert_eq!(
        parse_uri(address).map(|r| r.kind()),
        Some(ResourceKind::Skill)
    );
}

#[test]
fn installed_pack_addon_is_searchable_by_title_and_body() {
    use cairn_config::library::test_support;
    let workspace = tempfile::tempdir().unwrap();
    test_support::install_pack_lock(workspace.path(), "core", &[]);
    test_support::write_pack_item(
        workspace.path(),
        "core",
        LibraryKind::Addon,
        "searchable",
        "---\nname: Searchable\ndescription: Find the guide\n---\n\nQuillwort prompt.",
    );
    let documents = read_documents(&LibraryRoots::workspace(workspace.path()), None);
    assert_eq!(
        keys(&documents),
        [(SearchContentType::Addon, "searchable".into())]
    );
    assert_eq!(documents[0].title, "Searchable: Find the guide");
    assert!(documents[0].body.contains("Quillwort prompt."));
    assert_eq!(
        parse_uri("cairn://addons/searchable").unwrap().kind(),
        ResourceKind::Addon
    );
}

#[test]
fn an_untrusted_project_layer_is_not_indexed() {
    let workspace = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    skill(&project.path().join(".cairn"), "proj-only", "zebraword");
    let untrusted = LibraryRoots::workspace(workspace.path())
        .with_project(project_layer(project.path(), ProjectTrust::Untrusted));
    assert!(read_documents(&untrusted, None).is_empty());
    let trusted = LibraryRoots::workspace(workspace.path())
        .with_project(project_layer(project.path(), ProjectTrust::Trusted));
    assert_eq!(
        keys(&read_documents(&trusted, None)),
        [(SearchContentType::Skill, "proj-only".to_string())]
    );
}

#[test]
fn the_stamp_moves_with_a_definition_or_with_trust() {
    let workspace = tempfile::tempdir().unwrap();
    let project = tempfile::tempdir().unwrap();
    skill(&project.path().join(".cairn"), "proj-only", "one");
    let roots = |trust| {
        LibraryRoots::workspace(workspace.path()).with_project(project_layer(project.path(), trust))
    };
    let first = stamp(&roots(ProjectTrust::Trusted));
    assert_eq!(first, stamp(&roots(ProjectTrust::Trusted)));
    assert_ne!(
        first,
        stamp(&roots(ProjectTrust::Untrusted)),
        "trust is in the stamp"
    );
    skill(
        &project.path().join(".cairn"),
        "proj-only",
        "a longer body than before",
    );
    assert_ne!(
        first,
        stamp(&roots(ProjectTrust::Trusted)),
        "an edit moves it"
    );
}

#[tokio::test]
async fn each_search_sees_one_scopes_definitions() {
    struct Scoped;
    #[async_trait::async_trait]
    impl ExternalSource for Scoped {
        fn source_table(&self) -> &'static str {
            SOURCE
        }
        fn content_types(&self) -> &'static [SearchContentType] {
            &SearchContentType::LIBRARY
        }
        async fn scopes(&self, _db: &LocalDb) -> DbResult<Vec<String>> {
            Ok(vec![String::new(), "p".to_string()])
        }
        async fn documents(
            &self,
            _db: &LocalDb,
            scope: &str,
            _keys: Option<&[String]>,
        ) -> DbResult<Vec<ExternalDoc>> {
            let id = if scope.is_empty() {
                "from-workspace"
            } else {
                "from-project"
            };
            Ok(vec![ExternalDoc {
                content_type: SearchContentType::Skill,
                key: id.to_string(),
                title: id.to_string(),
                body: "quillwort".to_string(),
                created_at: 0,
            }])
        }
    }
    let db = cairn_core_base::storage::migrated_test_db("search-library-scopes.db").await;
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
           VALUES ('p', 'w', 'P', 'p', '/tmp/p', 1, 1);",
    )
    .await
    .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(dir.path()).unwrap();
    index.add_external_source(Arc::new(Scoped));
    index.rebuild(&db).await.unwrap();
    let names = Names::load(&db).await.unwrap();
    let found = |library_project: &str| {
        let filters = SearchFilters {
            content_types: Some(vec!["skill".to_string()]),
            library_project: Some(library_project.to_string()),
            ..Default::default()
        };
        let hits = index
            .search_in_projects(
                "quillwort",
                Some(filters),
                &["p".to_string(), String::new()],
            )
            .unwrap();
        hits.into_iter().map(|hit| hit.key).collect::<Vec<_>>()
    };
    assert_eq!(found("p"), ["skill:p:from-project"]);
    assert_eq!(found(""), ["skill::from-workspace"]);
    let rows = index
        .document_metadata(&["skill:p:from-project".to_string()])
        .await
        .unwrap();
    let project_hit = names.uri(&rows["skill:p:from-project"], None).unwrap();
    assert_eq!(project_hit, "cairn://p/p/skills/from-project");
    assert_eq!(
        parse_uri(&project_hit).map(|resource| resource.kind()),
        Some(ResourceKind::ProjectSkill)
    );
    let rows = index
        .document_metadata(&["skill::from-workspace".to_string()])
        .await
        .unwrap();
    assert_eq!(
        names.uri(&rows["skill::from-workspace"], None).as_deref(),
        Some("cairn://skills/from-workspace")
    );
}

#[tokio::test]
async fn installed_addon_is_discoverable_by_its_prompt_and_opens_by_address() {
    use cairn_config::library::test_support::{install_pack_lock, write_pack_item};

    let workspace = tempfile::tempdir().unwrap();
    let home = workspace.path();
    install_pack_lock(home, "starter", &[]);
    write_pack_item(
        home,
        "starter",
        LibraryKind::Addon,
        "inspect",
        "---\nname: Inspect\ndescription: Inspect a draft.\n---\nUse zephyrwort for the report.\n",
    );

    let db = cairn_core_base::storage::migrated_test_db("search-addon.db").await;
    let directory = tempfile::tempdir().unwrap();
    let index = SearchIndex::open_or_create(directory.path()).unwrap();
    index.add_external_source(Arc::new(LibraryDefinitions::new(home.to_path_buf())));
    index.rebuild(&db).await.unwrap();
    let filters = SearchFilters {
        content_types: Some(vec!["addon".into()]),
        library_project: Some(String::new()),
        ..Default::default()
    };
    let hits = index
        .search_in_projects("zephyrwort", Some(filters), &[String::new()])
        .unwrap();
    let keys: Vec<_> = hits.into_iter().map(|hit| hit.key).collect();
    assert_eq!(keys, ["addon::inspect"]);
    let rows = index.document_metadata(&keys).await.unwrap();
    let names = Names::load(&db).await.unwrap();
    let hit = names.uri(&rows["addon::inspect"], None).unwrap();
    assert_eq!(hit, "cairn://addons/inspect");
    assert_eq!(parse_uri(&hit).unwrap().kind(), ResourceKind::Addon);
}
