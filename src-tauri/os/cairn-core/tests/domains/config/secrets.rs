use cairn_config::mcp_servers::credential_key;
use cairn_core::config::secrets::testing::{hold_login, Place};
use cairn_core::config::secrets::*;
use cairn_core::security::broker;
use cairn_core::security::secret_store::open_for_test;
use cairn_packs::server_config::CredentialGeneration;
use std::path::Path;

fn stable(server: &str) -> CredentialGeneration {
    match static_witness(server) {
        StaticWitness::Stable(generation) => generation,
        other => panic!("expected a stable witness, got {other:?}"),
    }
}

#[test]
fn every_change_advances_the_witness_and_deletion_keeps_history() {
    open_for_test();
    let server = "witness-history";
    assert_eq!(static_witness(server), StaticWitness::Absent);
    let StaticWitness::Stable(first) = establish_static_witness(server) else {
        panic!("establishing an absent witness yields a stable one");
    };
    let mut seen = vec![first.clone()];
    for change in [
        &(|| set_secret(server, "TOKEN", "account-a")) as &dyn Fn() -> Result<(), String>,
        &|| delete_secret(server, "TOKEN"),
        &|| set_secret(server, "TOKEN", "account-a"),
        &|| set_config_value(server, "BIN", "/opt/tool"),
    ] {
        change().unwrap();
        let next = stable(server);
        assert_eq!(next.incarnation, first.incarnation);
        assert!(next.counter > seen.last().unwrap().counter);
        seen.push(next);
    }
    assert_eq!(
        establish_static_witness(server),
        StaticWitness::Stable(seen.pop().unwrap())
    );
}

#[test]
fn values_are_kept_apart_by_server_and_by_kind() {
    open_for_test();
    set_secret("kinds-a", "KEY", "a-value").unwrap();
    assert!(has_secret("kinds-a", "KEY").unwrap());
    assert!(!has_secret("kinds-b", "KEY").unwrap());
    set_config_value("kinds-b", "KEY", "/opt/b").unwrap();
    assert!(!has_secret("kinds-b", "KEY").unwrap());
    assert!(has_stored_value("kinds-b", "KEY").unwrap());
}

#[test]
fn a_place_follows_the_project_not_its_path() {
    let at = |key: &str, path: &'static str| {
        Place::resolve(key, |asked| Ok((asked == path).then(|| "p-1".to_string()))).unwrap()
    };
    let before = at("project//Users/me/repo/linear", "/Users/me/repo").unwrap();
    let after = at("project//home/me/repo/linear", "/home/me/repo").unwrap();
    assert_eq!(before, after);
    assert_ne!(before, at("linear", "").unwrap());
    assert_eq!(at("project//gone/linear", "/Users/me/repo"), None);
    for key in ["linear", "pack:tavily/api-key", "channel/telegram"] {
        assert_eq!(at(key, "").unwrap().name(), key);
    }
}

#[tokio::test]
async fn a_projects_credentials_follow_a_new_path_and_go_with_the_project() {
    open_for_test();
    let dir = tempfile::tempdir().unwrap();
    let db = std::sync::Arc::new(
        cairn_core_base::storage::LocalDb::open_migrated_for_test(dir.path().join("p.db"))
            .await
            .unwrap(),
    );
    db.execute_script(
        "INSERT INTO workspaces(id, name, created_at, updated_at) VALUES('w','W',1,1);
         INSERT INTO projects(id, workspace_id, name, key, repo_path, created_at, updated_at)
         VALUES('p-1','w','One','one','/old',1,1), ('p-2','w','Two','two','/two',1,1);",
    )
    .await
    .unwrap();
    broker::slot::install(db.clone());
    let key = |path: &str| credential_key("linear", Some(Path::new(path)));
    set_secret(&key("/old"), "KEY", "one-value").unwrap();
    set_secret(&key("/two"), "KEY", "two-value").unwrap();

    let repath = |path: &'static str| {
        let db = db.clone();
        async move {
            db.execute("UPDATE projects SET repo_path=?1 WHERE id='p-1'", (path,))
                .await
                .unwrap();
        }
    };
    repath("/new").await;
    assert_eq!(
        get_secret(&key("/new"), "KEY").unwrap().as_deref(),
        Some("one-value")
    );
    assert!(has_secret(&key("/old"), "KEY").is_err(), "never absent");
    let held = hold_login(&key("/new"), std::time::Duration::ZERO).unwrap();
    repath("/newer").await;
    assert!(hold_login(&key("/newer"), std::time::Duration::ZERO).is_err());
    drop(held);

    repath("/two").await;
    assert!(get_secret(&key("/two"), "KEY")
        .unwrap_err()
        .contains("More than one project"));

    repath("/new").await;
    forget_project("p-1").unwrap();
    assert!(!has_secret(&key("/new"), "KEY").unwrap());
    assert!(has_secret(&key("/two"), "KEY").unwrap());
}

#[test]
fn credential_key_scopes_projects_without_changing_workspace_keys() {
    assert_eq!(credential_key("linear", None), "linear");
    assert_eq!(
        credential_key("linear", Some(Path::new("/repo/a"))),
        "project//repo/a/linear"
    );
    for path in [None, Some(Path::new("/repo/a"))] {
        assert_eq!(
            server_of_credential_key(&credential_key("linear", path)),
            "linear"
        );
    }
}
