use super::{agent, fixture, git, operator, Fixture, PROJECT};
use cairn_core::config::{
    agents::{find_agent_in, resolve_agent},
    library::{LibraryKind, LibraryRoots, Origin, ResolveError},
    library_index, library_roots,
};
use cairn_core::projects::library_trust::trust;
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
