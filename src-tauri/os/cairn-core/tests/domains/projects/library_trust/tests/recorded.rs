use super::{agent, fixture, git, operator, Fixture, PROJECT};
use cairn_core::config::{
    agents::{find_agent_in, resolve_agent},
    library::{LibraryKind, LibraryRoots, Origin, ResolveError},
    library_index, library_roots,
    skills::{capture_execution_skill, resolve_skill},
    workflows::{get_workflow, FileWorkflow},
};
use cairn_core::projects::library_trust::{revoke, trust};
use cairn_core::search::sources::library::LibraryDefinitions;
use cairn_core_base::jj;
use cairn_db::storage::ExternalSource;
use cairn_domain::ExecutionSource;
use std::fs;
use std::path::Path;
use std::process::Command;

const SKILL: &str = "recorded-skill-fixture";
const WORKFLOW: &str = "recorded-workflow-fixture";

fn write(repo: &Path, path: &str, contents: &str) {
    let destination = repo.join(path);
    fs::create_dir_all(destination.parent().unwrap()).unwrap();
    fs::write(destination, contents).unwrap();
}

fn skill(prompt: &str) -> String {
    format!("---\nname: Fixture\ndescription: Recorded library fixture\n---\n\n{prompt}\n")
}

fn write_recorded_packages(repo: &Path, marker: &str) {
    let skill_dir = format!(".cairn/skills/{SKILL}");
    write(repo, &format!("{skill_dir}/SKILL.md"), &skill(marker));
    write(repo, &format!("{skill_dir}/references/value.md"), marker);
    let script = format!("{skill_dir}/scripts/read.sh");
    write(
        repo,
        &script,
        "#!/bin/sh\nset -eu\ncat \"$(dirname \"$0\")/../references/value.md\"\n",
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(repo.join(script), fs::Permissions::from_mode(0o755)).unwrap();
    }
    let workflow = format!(".cairn/workflows/{WORKFLOW}");
    write(
        repo,
        &format!("{workflow}/workflow.yaml"),
        "name: Fixture\n",
    );
    write(
        repo,
        &format!("{workflow}/main.ts"),
        "import { marker } from './marker';\nconsole.log(marker);\n",
    );
    write(
        repo,
        &format!("{workflow}/marker.ts"),
        &format!("export const marker = {marker:?};\n"),
    );
}

async fn roots(fx: &Fixture) -> LibraryRoots {
    library_roots::load(&fx.dbs.local, &fx.workspace, Some(PROJECT))
        .await
        .unwrap()
}

fn run_program(program: &Path, args: &[&Path]) -> String {
    let output = Command::new(program).args(args).output().unwrap();
    assert!(output.status.success(), "{program:?} {args:?}: {output:?}");
    String::from_utf8(output.stdout).unwrap().trim().to_string()
}

fn run_workflow(bun: &Path, workflow: &FileWorkflow) -> String {
    run_program(bun, &[Path::new("run"), &workflow.script_path])
}

fn observe(jj: &jj::JjEnv, store: &Path) -> String {
    let observed = jj::fetch_origin_observation(store, "main")
        .unwrap()
        .unwrap();
    jj::record_default_origin_observation(jj, store, "main", &observed).unwrap();
    observed
}

#[cfg(unix)]
#[tokio::test]
async fn recorded_library_consumers_follow_origin_without_moving_a_feature_checkout() {
    let Some(jj_bin) = cairn_vcs::jj::testing::jj_bin() else {
        return;
    };
    if cairn_common::skip_ledger::skip_without_bun() {
        return;
    }
    let bun = cairn_common::toolchain_path::locate_program("bun")
        .expect("bun is required to run the recorded workflow fixture");
    let fx = fixture().await;
    git(&fx.repo, &["init", "-q", "-b", "main"]);
    fx.write_agent("md", "checkout agent");
    write(
        &fx.repo,
        ".gitignore",
        &format!(
            ".cairn/skills/operator-local/\n.cairn/skills/{SKILL}/.env\n.cairn/agents/removed.md\n"
        ),
    );
    write(
        &fx.repo,
        ".cairn/agents/removed.md",
        &agent("md", "older agent"),
    );
    git(&fx.repo, &["add", "-f", ".gitignore", ".cairn"]);
    git(&fx.repo, &["commit", "-qm", "initial library"]);
    let local_main = git(&fx.repo, &["rev-parse", "main"]);

    let origin = fx._temp.path().join("origin.git");
    git(
        &fx.repo,
        &["clone", "-q", "--bare", ".", origin.to_str().unwrap()],
    );
    git(
        &fx.repo,
        &["remote", "add", "origin", origin.to_str().unwrap()],
    );
    let publisher = fx._temp.path().join("publisher");
    git(
        &fx.repo,
        &[
            "clone",
            "-q",
            origin.to_str().unwrap(),
            publisher.to_str().unwrap(),
        ],
    );

    git(&fx.repo, &["switch", "-qc", "feature"]);
    fx.write_agent("md", "unpushed feature agent");
    git(&fx.repo, &["commit", "-qam", "local modification"]);
    let feature = git(&fx.repo, &["rev-parse", "HEAD"]);
    write(
        &fx.repo,
        ".cairn/agents/untracked.md",
        &agent("md", "untracked agent"),
    );
    write(
        &fx.repo,
        ".cairn/skills/operator-local/SKILL.md",
        &skill("ignored local"),
    );
    write(
        &fx.repo,
        &format!(".cairn/skills/{SKILL}/.env"),
        "not part of the package",
    );
    let checkout_status = git(&fx.repo, &["status", "--porcelain=v1"]);

    write_recorded_packages(&publisher, "first recorded revision");
    write(
        &publisher,
        ".cairn/agents/helper.md",
        &agent("md", "first origin agent"),
    );
    git(&publisher, &["rm", "-q", ".cairn/agents/removed.md"]);
    git(&publisher, &["add", ".cairn"]);
    git(&publisher, &["commit", "-qm", "merged library changes"]);
    git(&publisher, &["push", "-q", "origin", "main"]);

    let jj = jj::environment_with_binary(jj_bin, &fx.workspace);
    let store = jj::project_store_dir(&fx.workspace, &fx.repo);
    jj::ensure_project_store_with_default(&jj, &store, &fx.repo, Some("main")).unwrap();
    let first_commit = observe(&jj, &store);
    assert_eq!(first_commit, git(&publisher, &["rev-parse", "HEAD"]));
    assert_ne!(first_commit, local_main);

    assert!(resolve_skill(&roots(&fx).await, SKILL).is_err());
    let trusted = trust(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    assert!(trusted.trusted);
    assert!(trusted.definitions.iter().any(|definition| {
        definition.kind == LibraryKind::Skill
            && definition.name == SKILL
            && definition.status == "active"
    }));

    let first = roots(&fx).await;
    let recorded = first.recorded_project.as_ref().unwrap();
    assert_eq!(recorded.commit, first_commit);
    assert!(recorded.origin_authority);
    library_roots::take_view_stats(&fx.workspace);
    assert_eq!(
        first.project.as_ref().unwrap().definitions_root,
        roots(&fx).await.project.as_ref().unwrap().definitions_root,
    );

    let warm = library_roots::take_view_stats(&fx.workspace);
    assert_eq!(warm.subtree_lookups, 1);
    assert_eq!(warm.committed_exports, 0);
    assert_eq!(warm.committed_files_written, 0);
    assert_eq!(warm.overlay_exports, 0);

    let index = library_index(&first);
    for (kind, id) in [
        (LibraryKind::Agent, "helper"),
        (LibraryKind::Skill, SKILL),
        (LibraryKind::Skill, "operator-local"),
        (LibraryKind::Workflow, WORKFLOW),
    ] {
        assert!(index[&(kind, id.into())].0.is_project(), "{kind:?}/{id}");
    }
    for name in ["removed", "untracked"] {
        assert!(resolve_agent(&first, name).unwrap_err().is_not_found());
        assert!(!index.contains_key(&(LibraryKind::Agent, name.into())));
    }
    assert_eq!(
        resolve_agent(&first, "helper").unwrap().item.prompt.trim(),
        "first origin agent"
    );
    assert_eq!(
        resolve_skill(&first, "operator-local")
            .unwrap()
            .item
            .prompt
            .trim(),
        "ignored local"
    );

    let search = LibraryDefinitions::new(fx.workspace.clone());
    let before = search
        .documents(&fx.dbs.local, PROJECT, None)
        .await
        .unwrap();
    assert!(before
        .iter()
        .any(|doc| doc.key == SKILL && doc.body.contains("first recorded revision")));
    assert!(before.iter().any(|doc| doc.key == "operator-local"));
    assert!(before
        .iter()
        .all(|doc| doc.key != "removed" && doc.key != "untracked"));

    let old_skill = resolve_skill(&first, SKILL).unwrap().item;
    let old_workflow = get_workflow(&first, WORKFLOW).unwrap().unwrap();
    assert!(!old_skill.dir_path.starts_with(&fx.repo));
    assert!(!old_workflow.dir_path.starts_with(&fx.repo));
    assert!(!old_skill.dir_path.join(".env").exists());
    let (old_pin, old_package) =
        capture_execution_skill(&first, SKILL, ExecutionSource::Explicit).unwrap();
    assert_eq!(old_pin.uri, format!("cairn://p/trust/skills/{SKILL}"));
    assert!(old_pin.has_scripts);
    assert_eq!(
        old_package.files["references/value.md"].as_slice(),
        b"first recorded revision"
    );
    let old_script = old_skill.dir_path.join("scripts/read.sh");
    assert_eq!(run_program(&old_script, &[]), "first recorded revision");
    assert_eq!(run_workflow(&bun, &old_workflow), "first recorded revision");

    write_recorded_packages(&publisher, "second recorded revision");
    write(
        &publisher,
        ".cairn/agents/helper.md",
        &agent("md", "second origin agent"),
    );
    git(&publisher, &["commit", "-qam", "advance merged library"]);
    git(&publisher, &["push", "-q", "origin", "main"]);
    assert_eq!(
        roots(&fx).await.recorded_project.unwrap().commit,
        first_commit
    );
    write(
        &fx.repo,
        ".cairn/skills/operator-local/SKILL.md",
        &skill("updated ignored local"),
    );
    let second_commit = observe(&jj, &store);
    assert_ne!(first_commit, second_commit);
    library_roots::take_view_stats(&fx.workspace);
    let second = roots(&fx).await;
    let advanced = library_roots::take_view_stats(&fx.workspace);
    assert_eq!(advanced.committed_exports, 1);
    assert!(advanced.committed_files_written > 0);
    assert_eq!(
        second.recorded_project.as_ref().unwrap().commit,
        second_commit
    );
    assert_eq!(
        resolve_agent(&second, "helper").unwrap().item.prompt.trim(),
        "second origin agent"
    );
    assert_eq!(
        resolve_skill(&second, "operator-local")
            .unwrap()
            .item
            .prompt
            .trim(),
        "updated ignored local"
    );
    let refreshed = search
        .documents(&fx.dbs.local, PROJECT, None)
        .await
        .unwrap();
    assert!(refreshed
        .iter()
        .any(|doc| doc.key == SKILL && doc.body.contains("second recorded revision")));
    assert!(refreshed
        .iter()
        .all(|doc| !doc.body.contains("first recorded revision")));
    let new_skill = resolve_skill(&second, SKILL).unwrap().item;
    let new_workflow = get_workflow(&second, WORKFLOW).unwrap().unwrap();
    let (new_pin, new_package) =
        capture_execution_skill(&second, SKILL, ExecutionSource::Explicit).unwrap();
    assert_ne!(old_pin.revision, new_pin.revision);
    assert_eq!(old_package.authority, new_package.authority);
    assert_eq!(
        run_program(&new_skill.dir_path.join("scripts/read.sh"), &[]),
        "second recorded revision"
    );
    assert_eq!(
        run_workflow(&bun, &new_workflow),
        "second recorded revision"
    );
    assert_eq!(run_program(&old_script, &[]), "first recorded revision");
    let (_, package, script) = cairn_core::execution::jobs::workflow::redispatch_package(
        &fx.workspace,
        &old_workflow.dir_path,
        &old_workflow.script_path,
    )
    .unwrap();
    assert_eq!(package, old_workflow.dir_path);
    assert_eq!(
        run_program(&bun, &[Path::new("run"), &script]),
        "first recorded revision"
    );

    assert_eq!(git(&fx.repo, &["branch", "--show-current"]), "feature");
    assert_eq!(git(&fx.repo, &["rev-parse", "HEAD"]), feature);
    assert_eq!(git(&fx.repo, &["rev-parse", "main"]), local_main);
    assert_eq!(
        git(&fx.repo, &["status", "--porcelain=v1"]),
        checkout_status
    );
    assert!(fs::read_to_string(fx.repo.join(".cairn/agents/helper.md"))
        .unwrap()
        .contains("unpushed feature agent"));

    revoke(&fx.dbs, &fx.workspace, PROJECT, &operator())
        .await
        .unwrap();
    let revoked = roots(&fx).await;
    assert!(resolve_skill(&revoked, SKILL).is_err());
    assert!(matches!(
        resolve_agent(&revoked, "helper"),
        Err(ResolveError::Untrusted { .. })
    ));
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
