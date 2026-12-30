use std::path::Path;
use std::sync::Arc;

use cairn_core::internal::orchestrator::Orchestrator;
use cairn_core::notifications::*;
use cairn_core::projects::library_trust::trust_for_test;
use cairn_core_base::db::DbState;
use cairn_core_base::project_config_store::{ProjectConfigStore, StoreEffect};
use cairn_core_base::services::testing::TestServicesBuilder;
use cairn_core_base::storage::{migrated_test_db, LocalDb, SearchIndex};

const MARKER: &str = "recipe-files-noticed";
const PRESET: &str = "cairnVersion: 1\nname: Ship\nexecution:\n  deliver: report\n";

struct Install {
    temp: tempfile::TempDir,
    db: Arc<LocalDb>,
    orch: Orchestrator,
}

async fn install(name: &str) -> Install {
    install_with(migrated_test_db(name).await)
}

fn install_with(db: LocalDb) -> Install {
    let temp = tempfile::tempdir().unwrap();
    let db = Arc::new(db);
    let home = temp.path().join("home");
    std::fs::create_dir_all(&home).unwrap();
    let state = DbState::new(
        db.clone(),
        Arc::new(SearchIndex::open_or_create(temp.path().join("search")).unwrap()),
    );
    let orch = Orchestrator::builder(
        Arc::new(state),
        Arc::new(TestServicesBuilder::new().build()),
        home,
        cairn_core::surface_testing::surface_ports(),
    )
    .build();
    crate::common::unit_test_defaults(&orch);
    Install { temp, db, orch }
}

impl Install {
    async fn project(&self, id: &str, checkout: &Path, source: &str) {
        self.db
            .execute(
                "INSERT INTO projects (id, workspace_id, name, key, repo_path, default_branch, config_source, created_at, updated_at)
                 VALUES (?1, 'default', ?1, ?1, ?2, 'main', ?3, 1, 1)",
                (id, checkout.to_str().unwrap(), source),
            )
            .await
            .unwrap();
    }

    async fn notice(&self, project: &str) -> Option<OperatorNotification> {
        let mut found: Vec<_> =
            list_operator_notifications(&self.orch, NotificationView::Open, Some(project))
                .await
                .unwrap()
                .into_iter()
                .filter(|entry| entry.summary.contains("no longer reads recipe files"))
                .collect();
        assert!(found.len() <= 1, "{found:#?}");
        found.pop()
    }

    fn upgraded(&self) -> bool {
        self.orch.migrate_role_model_pins().unwrap();
        self.orch.config_dir.join(MARKER).exists()
    }
}

fn write(path: std::path::PathBuf, text: &str) {
    std::fs::create_dir_all(path.parent().unwrap()).unwrap();
    std::fs::write(path, text).unwrap();
}

fn git(dir: &Path, args: &[&str]) {
    let output = cairn_core::internal::env::git()
        .args([
            "-c",
            "user.name=Test",
            "-c",
            "user.email=test@local.invalid",
        ])
        .args(args)
        .current_dir(dir)
        .output()
        .unwrap();
    assert!(output.status.success(), "git {args:?}: {output:?}");
}

#[tokio::test]
async fn an_upgrade_names_each_scopes_recipe_files_once_and_touches_none() {
    let fx = install("recipe-file-notices").await;
    let home = fx.orch.config_dir.clone();
    write(home.join("recipes/ship.yaml"), PRESET);
    write(
        home.join("recipes/graph.yml"),
        "name: Graph\nnodes: []\nedges: []\n",
    );
    write(home.join("recipes/broken.yaml"), "name: [");
    let long = "x".repeat(2_000);
    write(
        home.join("recipes/long.yaml"),
        &format!("execution: {{skills: [{long}]}}\n"),
    );

    let untrusted = fx.temp.path().join("untrusted");
    write(
        untrusted.join(".cairn/recipes/planted.yaml"),
        "execution: {agent: planted-instructions}\n",
    );
    fx.project("untrusted", &untrusted, "in_tree").await;

    let held = fx.temp.path().join("held");
    write(held.join(".cairn/recipes/checkout-only.yaml"), PRESET);
    fx.project("held", &held, "workspace").await;
    let author = cairn_common::identity::PrincipalRef::Machine {
        device_id: "desk".into(),
    };
    let store = ProjectConfigStore::initialize(&home, "held", &author).unwrap();
    store
        .transaction(
            store.snapshot().unwrap().sha(),
            &author,
            "seed",
            &[StoreEffect::Write {
                path: "recipes/stored.yaml".into(),
                bytes: PRESET.into(),
            }],
        )
        .unwrap();

    assert!(fx.upgraded());
    let workspace = fx.notice("workspace").await.unwrap();
    for line in [
        r#"recipes/ship.yaml: execution: {"deliver":"report"}"#,
        "recipes/graph.yml: a step graph",
        "recipes/broken.yaml: not readable as YAML",
        "(shortened; the file has the rest)",
    ] {
        assert!(workspace.summary.contains(line), "{}", workspace.summary);
    }
    assert!(workspace.summary.len() < 1_500, "{}", workspace.summary);
    let project = fx.notice("untrusted").await.unwrap();
    assert!(project.summary.contains(".cairn/recipes/planted.yaml"));
    assert!(
        !project.summary.contains("planted-instructions"),
        "{}",
        project.summary
    );
    let stored = fx.notice("held").await.unwrap();
    assert!(
        stored
            .summary
            .contains(".cairn/recipes/stored.yaml: execution"),
        "{}",
        stored.summary
    );
    assert!(!stored.summary.contains("checkout-only"));
    for entry in [&workspace, &project, &stored] {
        assert_eq!(entry.source_uri, "cairn://skills/recipe-authoring");
    }

    write(home.join("recipes/later.yaml"), PRESET);
    assert!(fx.upgraded());
    assert_eq!(
        fx.notice("workspace").await.unwrap().summary,
        workspace.summary
    );
    assert_eq!(
        std::fs::read_to_string(home.join("recipes/ship.yaml")).unwrap(),
        PRESET
    );
    assert!(untrusted.join(".cairn/recipes/planted.yaml").exists());
}

#[tokio::test]
async fn an_upgrade_finishes_while_the_boot_trust_load_is_stopped_on_the_blocked_runtime() {
    use cairn_core::projects::library_trust::{refresh_pause, registry_source};

    let fx = install("recipe-file-notice-boot-load").await;
    let (read, _go) = refresh_pause::install(&registry_source(&fx.db));
    read.await.unwrap();

    let (finished, has_finished) = std::sync::mpsc::channel();
    let orch = fx.orch.clone();
    std::thread::spawn(move || finished.send(orch.migrate_role_model_pins()));
    // WHY: a blocking wait, so this runtime's only thread cannot run the boot load meanwhile.
    has_finished
        .recv_timeout(std::time::Duration::from_secs(60))
        .expect("the upgrade waited on the boot trust load")
        .unwrap();
    assert!(fx.orch.config_dir.join(MARKER).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn a_linked_recipe_file_or_folder_is_named_but_never_followed() {
    use std::os::unix::fs::symlink;

    let fx = install("recipe-file-links").await;
    let outside = fx.temp.path().join("outside");
    write(
        outside.join("secret.yaml"),
        "execution: {agent: outside-secret}\n",
    );
    let home = &fx.orch.config_dir;
    write(home.join("recipes/ship.yaml"), PRESET);
    symlink(
        outside.join("secret.yaml"),
        home.join("recipes/linked.yaml"),
    )
    .unwrap();

    for (id, trusted) in [("trusted", true), ("untrusted", false)] {
        let checkout = fx.temp.path().join(id);
        std::fs::create_dir_all(checkout.join(".cairn")).unwrap();
        symlink(&outside, checkout.join(".cairn/recipes")).unwrap();
        fx.project(id, &checkout, "in_tree").await;
        if trusted {
            trust_for_test(&fx.db, id).await;
        }
    }
    let parent = fx.temp.path().join("parent");
    std::fs::create_dir_all(&parent).unwrap();
    write(
        fx.temp.path().join("elsewhere/recipes/secret.yaml"),
        "execution: {agent: outside-secret}\n",
    );
    symlink(fx.temp.path().join("elsewhere"), parent.join(".cairn")).unwrap();
    fx.project("parent", &parent, "in_tree").await;
    trust_for_test(&fx.db, "parent").await;

    assert!(fx.upgraded());
    let workspace = fx.notice("workspace").await.unwrap().summary;
    assert!(
        workspace.contains("recipes/ship.yaml: execution")
            && workspace.contains("recipes/linked.yaml: a link"),
        "{workspace}"
    );
    let trusted = fx.notice("trusted").await.unwrap().summary;
    assert!(trusted.contains(".cairn/recipes: a link"), "{trusted}");
    let untrusted = fx.notice("untrusted").await.unwrap().summary;
    assert!(untrusted.contains(".cairn/recipes"), "{untrusted}");
    for summary in [&workspace, &trusted, &untrusted] {
        assert!(!summary.contains("secret"), "{summary}");
    }
    assert!(fx.notice("parent").await.is_none());
}

#[tokio::test]
async fn an_install_that_finished_the_agent_upgrade_still_gets_its_recipe_notice() {
    use cairn_config::agent_pins::RetiredPinUpgrade;
    use cairn_db::storage::{MigrationRunner, TURSO_MIGRATIONS};

    let data = tempfile::tempdir().unwrap();
    let db = LocalDb::open_unsynced_for_test(data.path().join("previous-release.turso.db"))
        .await
        .unwrap();
    let cut = TURSO_MIGRATIONS
        .iter()
        .position(|migration| migration.name() == "retire_recipe_rows")
        .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[..cut].to_vec())
        .run(&db)
        .await
        .unwrap();
    db.execute(
        "INSERT INTO operator_upgrade_notices (entry_key, project_id, category, resource, summary, created_at)
         VALUES ('notice:retired-core-agents:workspace:refused-recipes', 'workspace', 'refused-recipes', 'recipes',
                 'Update these recipes before launching them again:', 1)",
        (),
    )
    .await
    .unwrap();
    MigrationRunner::new(TURSO_MIGRATIONS[cut..].to_vec())
        .run(&db)
        .await
        .unwrap();

    let fx = install_with(db);
    let home = &fx.orch.config_dir;
    for phase in [RetiredPinUpgrade::Models, RetiredPinUpgrade::Cleanup] {
        write(home.join(phase.marker()), "");
    }
    write(home.join("recipes/ship.yaml"), PRESET);

    assert!(fx.upgraded());
    let notice = fx.notice("workspace").await.unwrap();
    assert!(
        notice.summary.contains("recipes/ship.yaml: execution"),
        "{}",
        notice.summary
    );
    let open = list_operator_notifications(&fx.orch, NotificationView::Open, Some("workspace"))
        .await
        .unwrap();
    assert!(
        !open
            .iter()
            .any(|entry| entry.summary.contains("Update these recipes")),
        "{open:#?}"
    );
}

#[tokio::test]
async fn a_project_that_cannot_be_read_is_retried_without_repeating_the_rest() {
    let fx = install("recipe-file-notice-retry").await;
    write(fx.orch.config_dir.join("recipes/ship.yaml"), PRESET);
    let checkout = fx.temp.path().join("unmounted");
    fx.project("late", &checkout, "in_tree").await;

    assert!(!fx.upgraded());
    let first = fx.notice("workspace").await.unwrap();
    assert!(fx.notice("late").await.is_none());

    write(checkout.join(".cairn/recipes/late.yaml"), PRESET);
    assert!(fx.upgraded());
    assert_eq!(fx.notice("workspace").await.unwrap().summary, first.summary);
    assert!(fx
        .notice("late")
        .await
        .unwrap()
        .summary
        .contains(".cairn/recipes/late.yaml"));
}

#[cfg(unix)]
#[tokio::test]
async fn a_recipe_folder_that_opens_but_cannot_be_listed_is_retried() {
    use std::os::unix::fs::PermissionsExt;

    let fx = install("recipe-file-notice-unlisted").await;
    let checkout = fx.temp.path().join("checkout");
    let recipes = checkout.join(".cairn/recipes");
    write(recipes.join("ship.yaml"), PRESET);
    fx.project("unlisted", &checkout, "in_tree").await;
    let mode = |mode| {
        std::fs::set_permissions(&recipes, std::fs::Permissions::from_mode(mode)).unwrap();
    };

    // WHY: listing an open folder needs search permission on it, which opening it does not.
    mode(0o400);
    let ignores_permissions = std::fs::metadata(recipes.join("ship.yaml")).is_ok();
    let upgraded = !ignores_permissions && fx.upgraded();
    mode(0o700);
    if ignores_permissions {
        return;
    }
    assert!(!upgraded);
    assert!(fx.notice("unlisted").await.is_none());

    assert!(fx.upgraded());
    assert!(fx.notice("unlisted").await.is_some());
}

#[tokio::test]
async fn a_project_with_an_origin_is_read_from_its_recorded_default_branch() {
    let Some(bin) = cairn_core_base::jj::testing::jj_bin() else {
        return;
    };
    let fx = install("recipe-file-notice-origin").await;
    let origin = fx.temp.path().join("origin.git");
    let checkout = fx.temp.path().join("checkout");
    let other = fx.temp.path().join("other");
    git(
        fx.temp.path(),
        &["init", "-q", "--bare", "-b", "main", "origin.git"],
    );
    git(fx.temp.path(), &["clone", "-q", "origin.git", "checkout"]);
    git(&checkout, &["checkout", "-q", "-B", "main"]);
    write(checkout.join(".gitignore"), ".cairn/recipes/local.yaml\n");
    write(checkout.join(".cairn/recipes/deleted.yaml"), PRESET);
    write(checkout.join(".cairn/recipes/kept.yaml"), PRESET);
    git(&checkout, &["add", "-A"]);
    git(&checkout, &["commit", "-qm", "recipes"]);
    git(&checkout, &["push", "-q", "origin", "main"]);
    git(fx.temp.path(), &["clone", "-q", "origin.git", "other"]);
    std::fs::remove_file(other.join(".cairn/recipes/deleted.yaml")).unwrap();
    write(other.join(".cairn/recipes/merged.yml"), PRESET);
    #[cfg(unix)]
    std::os::unix::fs::symlink("kept.yaml", other.join(".cairn/recipes/linked.yaml")).unwrap();
    git(&other, &["add", "-A"]);
    git(&other, &["commit", "-qm", "merged elsewhere"]);
    git(&other, &["push", "-q", "origin", "main"]);
    git(&checkout, &["fetch", "-q", "origin"]);
    git(fx.temp.path(), &["clone", "-q", "origin.git", "guest"]);
    let guest = fx.temp.path().join("guest");
    write(guest.join(".cairn/recipes/local.yaml"), PRESET);
    write(checkout.join(".cairn/recipes/local.yaml"), PRESET);
    write(checkout.join(".cairn/recipes/untracked.yaml"), PRESET);
    assert!(origin.exists());

    fx.project("shared", &checkout, "in_tree").await;
    trust_for_test(&fx.db, "shared").await;
    fx.project("guest", &guest, "in_tree").await;
    let home = &fx.orch.config_dir;
    let jj = cairn_core_base::jj::environment(&bin, home);
    for project in [&checkout, &guest] {
        let store = cairn_core_base::jj::project_store_dir(home, project);
        cairn_core_base::jj::ensure_project_store(&jj, &store, project).unwrap();
        cairn_core_base::jj::import_git_with_remote_authority(&jj, &store, "main").unwrap();
    }

    assert!(fx.upgraded());
    let summary = fx.notice("shared").await.unwrap().summary;
    for named in ["kept.yaml", "merged.yml", "local.yaml"] {
        let line = format!(r#".cairn/recipes/{named}: execution: {{"deliver":"report"}}"#);
        assert!(summary.contains(&line), "{named}: {summary}");
    }
    #[cfg(unix)]
    assert!(
        summary.contains(".cairn/recipes/linked.yaml: a link"),
        "{summary}"
    );
    for absent in ["deleted.yaml", "untracked.yaml", "project-library-views"] {
        assert!(!summary.contains(absent), "{absent}: {summary}");
    }
    let paths_only = fx.notice("guest").await.unwrap().summary;
    for named in ["kept.yaml", "merged.yml", "local.yaml"] {
        assert!(paths_only.contains(named), "{named}: {paths_only}");
    }
    assert!(!paths_only.contains("deliver"), "{paths_only}");
}
