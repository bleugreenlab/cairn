use cairn_common::protocol::DispatchOrigin;
use cairn_core::address_read::{gate, revision_file, AddressRead, AddressReadError};
use cairn_core::internal::orchestrator::Orchestrator;

#[tokio::test]
async fn revision_file_reads_only_the_requested_commit_without_a_job() {
    use std::sync::Arc;

    use cairn_core_base::db::DbState;
    use cairn_core_base::services::testing::TestServicesBuilder;
    use cairn_core_base::storage::LocalDb;
    use cairn_db::storage::SearchIndex;

    let home = tempfile::tempdir().unwrap();
    let repo = home.path().join("repo");
    std::fs::create_dir(&repo).unwrap();
    let git = |args: &[&str]| {
        let output = std::process::Command::new("git")
            .args(["-c", "user.name=t", "-c", "user.email=t@example.com"])
            .args(args)
            .current_dir(&repo)
            .output()
            .unwrap();
        assert!(output.status.success(), "{args:?}: {output:?}");
        String::from_utf8(output.stdout).unwrap().trim().to_string()
    };
    git(&["init", "-b", "main", "-q"]);
    std::fs::write(repo.join("file.rs"), "old\n\n  literal source\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "old"]);
    let old = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("file.rs"), "new\n").unwrap();
    std::fs::write(repo.join("new.rs"), "not in the old commit\n").unwrap();
    git(&["add", "."]);
    git(&["commit", "-qm", "new"]);
    let new = git(&["rev-parse", "HEAD"]);
    std::fs::write(repo.join("file.rs"), "uncommitted\n").unwrap();

    let db = LocalDb::open_migrated_for_test(home.path().join("test.db"))
        .await
        .unwrap();
    db.execute_script(format!(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES ('w', 'W', 1, 1);
             INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
               VALUES ('pa', 'w', 'A', 'a', '{}', 1, 1);",
        repo.display()
    ))
    .await
    .unwrap();
    let index = Arc::new(SearchIndex::open_or_create(home.path().join("index")).unwrap());
    let orch = Orchestrator::builder(
        Arc::new(DbState::new(Arc::new(db), index)),
        Arc::new(TestServicesBuilder::new().build()),
        home.path().to_path_buf(),
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    let jj = cairn_core_base::jj::environment(&orch.jj_binary_path, &orch.config_dir);
    let store = cairn_core_base::jj::project_store_dir(&orch.config_dir, &repo);
    cairn_core_base::jj::ensure_project_store(&jj, &store, &repo).unwrap();

    for (commit, body) in [(&old, "old\n\n  literal source\n"), (&new, "new\n")] {
        let read = read_address(&orch, &format!("file:file.rs?branch={commit}"), Some("pa"))
            .await
            .unwrap();
        assert!(!read.failed, "{}", read.body);
        assert_eq!(read.body, body);
        assert_eq!(read.revision.as_deref(), Some(commit.as_str()));
    }
    for (uri, project) in [
        (format!("file:new.rs?branch={old}"), "pa"),
        ("file:file.rs?branch=missing-revision".into(), "pa"),
        (format!("file:file.rs?branch={old}"), "a"),
    ] {
        let read = read_address(&orch, &uri, Some(project)).await.unwrap();
        assert!(read.failed, "{uri}");
        assert_eq!(read.revision, None);
    }
    assert!(
        read_address(&orch, &format!("file:file.rs?branch={old}"), None)
            .await
            .is_err()
    );
}

#[test]
fn revision_file_requires_a_normalized_path_and_one_revision() {
    assert_eq!(
        revision_file("file:src/with spaces.rs?branch=main").unwrap(),
        ("src/with spaces.rs".into(), "main".into())
    );
    for target in [
        "file:",
        "file:src/lib.rs",
        "file:src/lib.rs?branch=",
        "file:src/lib.rs?branch=main&branch=old",
        "file:src/lib.rs?branch=main&offset=5",
        "file:?branch=main",
        "file:/src/lib.rs?branch=main",
        "file://src/lib.rs?branch=main",
        "file:C:/src/lib.rs?branch=main",
        "file:C:lib.rs?branch=main",
        r"file:src\lib.rs?branch=main",
        "file:./src/lib.rs?branch=main",
        "file:src/../lib.rs?branch=main",
        "file:src/./lib.rs?branch=main",
        "file:src//lib.rs?branch=main",
        "file:src/?branch=main",
        "file:src/\0lib.rs?branch=main",
    ] {
        assert!(revision_file(target).is_err(), "{target}");
    }
}

#[test]
fn only_resolving_cairn_addresses_pass_the_gate() {
    for uri in [
        "cairn://p/cairn/42",
        " cairn://p/cairn/t/general/todos?limit=5 ",
    ] {
        assert!(gate(uri).is_ok(), "{uri}");
    }
    for uri in [
        "file:src/lib.rs",
        "cairn://nope",
        "cairn://p/cairn/t/design-review/procedures",
    ] {
        assert!(
            matches!(gate(uri), Err(AddressReadError::NotAnAddress(_))),
            "{uri}"
        );
    }
}

async fn read_address(
    orch: &Orchestrator,
    uri: &str,
    project_id: Option<&str>,
) -> Result<AddressRead, AddressReadError> {
    cairn_core::address_read::read_address(orch, uri, project_id, DispatchOrigin::DesktopOperator)
        .await
}
