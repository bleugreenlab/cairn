use super::{agent, fixture, git, operator, Fixture, PROJECT};
use cairn_config::skills::resolve_skill;
use cairn_core::config::{
    agents::{find_agent_in, resolve_agent},
    library::{LibraryKind, LibraryRoots, Origin, ResolveError},
    library_index,
};
use cairn_core::projects::library_trust::trust;
use cairn_core_base::jj;
use cairn_core_base::library_roots;
use std::fs;
use std::path::Path;

fn write(repo: &Path, path: &str, contents: &str) {
    let destination = repo.join(path);
    fs::create_dir_all(destination.parent().unwrap()).unwrap();
    fs::write(destination, contents).unwrap();
}

fn skill(prompt: &str) -> String {
    format!("---\nname: Fixture\ndescription: Recorded library fixture\n---\n\n{prompt}\n")
}

async fn roots(fx: &Fixture) -> LibraryRoots {
    library_roots::load(&fx.dbs.local, &fx.workspace, Some(PROJECT))
        .await
        .unwrap()
}

fn observe(jj: &jj::JjEnv, store: &Path) -> String {
    let observed = jj::fetch_origin_observation(store, "main")
        .unwrap()
        .unwrap();
    jj::record_default_origin_observation(jj, store, "main", &observed).unwrap();
    observed
}

struct Published {
    fx: Fixture,
    publisher: std::path::PathBuf,
    jj: jj::JjEnv,
    store: std::path::PathBuf,
}

impl Published {
    async fn new(jj_bin: String) -> Self {
        let fx = fixture().await;
        git(&fx.repo, &["init", "-q", "-b", "main"]);
        write(&fx.repo, "README.md", "Lagging checkout\n");
        write(&fx.repo, ".gitignore", ".cairn/skills/local-*/\n");
        git(&fx.repo, &["add", "."]);
        git(&fx.repo, &["commit", "-qm", "initial"]);
        let origin = fx._temp.path().join("origin.git");
        let origin_path = origin.to_str().unwrap();
        git(&fx.repo, &["clone", "-q", "--bare", ".", origin_path]);
        git(&fx.repo, &["remote", "add", "origin", origin_path]);
        let publisher = fx._temp.path().join("publisher");
        git(
            &fx.repo,
            &["clone", "-q", origin_path, publisher.to_str().unwrap()],
        );
        let jj = jj::environment_with_binary(jj_bin, &fx.workspace);
        let store = jj::project_store_dir(&fx.workspace, &fx.repo);
        jj::ensure_project_store_with_default(&jj, &store, &fx.repo, Some("main")).unwrap();
        Self {
            fx,
            publisher,
            jj,
            store,
        }
    }

    fn publish(&self) {
        git(&self.publisher, &["add", "-f", "."]);
        git(&self.publisher, &["commit", "-qm", "library"]);
        git(&self.publisher, &["push", "-q", "origin", "main"]);
        observe(&self.jj, &self.store);
    }

    async fn trust(&self) -> cairn_core::projects::library_trust::ProjectLibraryStatus {
        trust(&self.fx.dbs, &self.fx.workspace, PROJECT, &operator())
            .await
            .unwrap()
    }
}

#[cfg(unix)]
fn link(repo: &Path, path: &str, target: &str) {
    let destination = repo.join(path);
    fs::create_dir_all(destination.parent().unwrap()).unwrap();
    std::os::unix::fs::symlink(target, destination).unwrap();
}

#[cfg(unix)]
#[tokio::test]
async fn a_committed_link_breaks_only_the_definition_that_contains_it() {
    use cairn_core::config::library::test_support::{install_pack_lock, write_pack_item};

    let Some(jj_bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let project = Published::new(jj_bin).await;
    let (fx, publisher) = (&project.fx, &project.publisher);
    write(publisher, ".cairn/agents/helper.md", &agent("md", "helper"));
    write(
        publisher,
        ".cairn/skills/healthy/SKILL.md",
        &skill("healthy"),
    );
    write(publisher, ".cairn/skills/shared/SKILL.md", &skill("shared"));
    write(publisher, ".cairn/config.yaml", "setupCommands: []\n");
    link(publisher, ".cairn/README.md", "../README.md");
    link(publisher, ".cairn/agents/notes", "../../README.md");
    link(
        publisher,
        ".cairn/skills/shared/references/guide.md",
        "../../../../README.md",
    );
    link(publisher, ".cairn/skills/local-linked", "healthy");
    link(publisher, ".cairn/agents/linked.md", "helper.md");
    project.publish();

    write(
        &fx.repo,
        ".cairn/skills/local-linked/SKILL.md",
        &skill("ignored local"),
    );
    write(&fx.workspace, "agents/other.md", &agent("md", "workspace"));
    write(&fx.workspace, "agents/linked.md", &agent("md", "workspace"));
    install_pack_lock(&fx.workspace, "extras", &[]);
    for name in ["shared", "packed"] {
        write_pack_item(
            &fx.workspace,
            "extras",
            LibraryKind::Skill,
            name,
            &skill("pack"),
        );
    }
    let status = project.trust().await;

    let library = roots(fx).await;
    assert_eq!(library.unavailable_project, None);
    assert!(resolve_agent(&library, "helper")
        .unwrap()
        .origin
        .is_project());
    assert!(resolve_agent(&library, "other")
        .unwrap()
        .origin
        .is_workspace());
    assert!(resolve_skill(&library, "healthy")
        .unwrap()
        .origin
        .is_project());
    assert_eq!(
        resolve_skill(&library, "packed").unwrap().origin.pack_id(),
        Some("extras")
    );
    let broken = [
        (
            resolve_skill(&library, "shared").unwrap_err(),
            ".cairn/skills/shared/references/guide.md",
        ),
        (
            resolve_skill(&library, "Local-Linked").unwrap_err(),
            ".cairn/skills/local-linked",
        ),
        (
            resolve_agent(&library, "linked").unwrap_err(),
            ".cairn/agents/linked.md",
        ),
    ];
    for (error, path) in &broken {
        assert!(
            matches!(error, ResolveError::Broken { origin, .. } if origin.is_project()),
            "{error:?}"
        );
        let message = error.to_string();
        assert!(message.contains(path), "{message}");
        assert!(message.contains("symbolic link"), "{message}");
    }
    for (kind, name) in [
        (LibraryKind::Skill, "shared"),
        (LibraryKind::Skill, "local-linked"),
        (LibraryKind::Agent, "linked"),
    ] {
        let listed = status
            .definitions
            .iter()
            .filter(|definition| definition.kind == kind && definition.name == name)
            .collect::<Vec<_>>();
        assert_eq!(listed.len(), 1, "{kind} {name}");
        assert!(listed[0]
            .error
            .as_deref()
            .is_some_and(|error| error.contains("symbolic link")));
    }
    assert_eq!(status.definitions.len(), 5, "{:?}", status.definitions);

    let view = &library.project.as_ref().unwrap().definitions_root;
    for outside in ["README.md", "config.yaml", "agents/notes", "skills/shared"] {
        assert!(!view.join(outside).exists(), "{outside}");
    }
    assert_eq!(
        roots(fx).await.recorded_project.unwrap().broken,
        library.recorded_project.unwrap().broken,
        "a reused view still reports what it left out"
    );
}

#[cfg(unix)]
#[tokio::test]
async fn a_linked_kind_folder_refuses_only_that_kind() {
    use cairn_core::config::library::test_support::{install_pack_lock, write_pack_item};

    let Some(jj_bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let project = Published::new(jj_bin).await;
    write(
        &project.publisher,
        ".cairn/agents/helper.md",
        &agent("md", "helper"),
    );
    link(&project.publisher, ".cairn/skills", "../shared-skills");
    project.publish();
    write(
        &project.fx.workspace,
        "skills/mine/SKILL.md",
        &skill("workspace"),
    );
    install_pack_lock(&project.fx.workspace, "extras", &[]);
    write_pack_item(
        &project.fx.workspace,
        "extras",
        LibraryKind::Skill,
        "packed",
        &skill("pack"),
    );
    project.trust().await;

    let library = roots(&project.fx).await;
    assert!(resolve_agent(&library, "helper").is_ok());
    let index = library_index(&library);
    let rows = cairn_config::skills::list_skill_rows(&library).unwrap();
    for name in ["mine", "packed"] {
        assert!(resolve_skill(&library, name).is_err());
        assert!(!index.contains_key(&(LibraryKind::Skill, name.into())));
        let row = rows.iter().find(|row| row.name == name).unwrap();
        assert_eq!(row.status.as_str(), "blocked");
        assert!(row.origin_label().contains("`.cairn/skills`"));
    }
    assert!(index.contains_key(&(LibraryKind::Agent, "helper".into())));
    assert!(resolve_skill(&library, "cairn://packs/extras/skills/packed").is_ok());
    let error = resolve_skill(&library, "mine").unwrap_err();
    assert!(error
        .to_string()
        .contains("`.cairn/skills` is a symbolic link"));
}

#[tokio::test]
async fn trust_lists_the_recorded_default_before_and_after_trusting() {
    let Some(jj_bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    let project = Published::new(jj_bin).await;
    let fx = &project.fx;
    write(
        &project.publisher,
        ".cairn/agents/merged.md",
        &agent("md", "merged"),
    );
    project.publish();
    cairn_core::projects::library_trust::refresh(&fx.dbs, None)
        .await
        .unwrap();
    let names = |status: &cairn_core::projects::library_trust::ProjectLibraryStatus| {
        status
            .definitions
            .iter()
            .map(|definition| (definition.name.clone(), definition.status))
            .collect::<Vec<_>>()
    };

    assert!(!fx.repo.join(".cairn").exists());
    let before = fx.status().await;
    assert!(!before.trusted);
    assert_eq!(before.library_source.as_deref(), Some("main@origin"));
    assert_eq!(names(&before), [("merged".into(), "untrusted")]);
    assert!(resolve_agent(&roots(fx).await, "merged").is_err());

    fx.write_agent("md", "checkout only");
    assert_eq!(names(&fx.status().await), [("merged".into(), "untrusted")]);

    let after = project.trust().await;
    assert_eq!(names(&after), [("merged".into(), "active")]);
    let library = roots(fx).await;
    assert!(resolve_agent(&library, "merged").is_ok());
    let commit = library.recorded_project.as_ref().unwrap().commit.clone();
    assert!(library.project_read_notice().unwrap().contains(&commit));
    let boot = library.project_boot_notice().unwrap();
    assert!(boot.contains("main@origin"), "{boot}");
    assert!(!boot.contains(&commit), "{boot}");

    git(&project.publisher, &["rm", "-qr", ".cairn"]);
    write(&project.publisher, ".cairn/config.yaml", "checks: {}\n");
    project.publish();
    let empty = roots(fx).await;
    assert!(empty.recorded_project.is_some());
    assert_eq!(empty.project_boot_notice(), None);
}

#[tokio::test]
async fn trust_reports_an_unreadable_recorded_default_before_trusting() {
    let fx = fixture().await;
    git(&fx.repo, &["init", "-q", "-b", "main"]);
    fx.write_agent("md", "checkout only");
    git(
        &fx.repo,
        &["remote", "add", "origin", "https://example.invalid/x"],
    );
    let status = fx.status().await;
    assert!(!status.trusted);
    assert!(status.definitions.is_empty());
    assert!(status.configuration.is_empty());
    assert_eq!(status.library_source, None);
    let error = status.library_error.unwrap();
    assert!(
        error.contains("main@origin") && error.contains("finish project setup"),
        "{error}"
    );
}

#[tokio::test]
async fn library_consumers_distinguish_local_projects_and_unavailable_origin() {
    let fx = fixture().await;
    git(&fx.repo, &["init", "-q", "-b", "main"]);
    fx.write_agent("md", "local only");
    git(&fx.repo, &["add", ".cairn"]);
    git(&fx.repo, &["commit", "-qm", "local library"]);
    write(
        &fx.workspace,
        "agents/helper.md",
        &agent("md", "workspace fallback"),
    );
    trust(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    let local = roots(&fx).await;
    let helper = resolve_agent(&local, "helper").unwrap();
    assert!(helper.origin.is_project());
    assert_eq!(helper.item.prompt.trim(), "local only");

    let origin = fx._temp.path().join("origin.git");
    git(
        &fx.repo,
        &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
    );
    git(
        &fx.repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    let unavailable = roots(&fx).await;
    let workspace_agent = find_agent_in(&unavailable, &Origin::Workspace, "helper").unwrap();
    assert_eq!(workspace_agent.item.prompt.trim(), "workspace fallback");
    assert!(unavailable
        .project_read_notice()
        .unwrap()
        .contains("recorded default"));
    assert!(matches!(
        resolve_agent(&unavailable, "helper"),
        Err(ResolveError::Invalid { .. })
    ));
    assert_eq!(
        library_index(&unavailable)[&(LibraryKind::Agent, "helper".into())].0,
        Origin::Workspace
    );
}
